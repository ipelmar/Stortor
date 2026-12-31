// Package gateway serves locally stored UnixFS content over a loopback HTTP API.
package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
)

type BlockReader interface {
	Get(cid.Cid) (stortor.Block, error)
}

func NewHandler(repository BlockReader) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("X-Content-Type-Options", "nosniff")
		response.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'")
		if request.Method != "GET" && request.Method != "HEAD" {
			response.Header().Set("Allow", "GET, HEAD")
			http.Error(response, "method not allowed", 405)
			return
		}
		if !strings.HasPrefix(request.URL.Path, "/ipfs/") {
			http.NotFound(response, request)
			return
		}
		components := strings.Split(strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/ipfs/"), "/"), "/")
		identifier, err := cid.Decode(components[0])
		if err != nil {
			http.Error(response, "invalid CID", 400)
			return
		}
		for _, name := range components[1:] {
			if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "\\\x00") {
				http.Error(response, "invalid path", 400)
				return
			}
			block, err := repository.Get(identifier)
			if err != nil {
				http.NotFound(response, request)
				return
			}
			directory, err := unixfs.DecodeFileNode(block.Data)
			if err != nil || !directory.IsDirectory {
				http.NotFound(response, request)
				return
			}
			found := false
			for _, link := range directory.Links {
				if link.Name == name {
					identifier = link.CID
					found = true
					break
				}
			}
			if !found {
				http.NotFound(response, request)
				return
			}
		}
		block, err := repository.Get(identifier)
		if err != nil {
			http.NotFound(response, request)
			return
		}
		if identifier.Type() == cid.DagProtobuf {
			directory, err := unixfs.DecodeFileNode(block.Data)
			if err == nil && directory.IsDirectory {
				response.Header().Set("Content-Type", "application/json")
				if request.Method == "GET" {
					_ = json.NewEncoder(response).Encode(directory.Links)
				}
				return
			}
		}
		etag := `"` + identifier.String() + `"`
		response.Header().Set("ETag", etag)
		response.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		response.Header().Set("Content-Type", "application/octet-stream")
		get := func(id cid.Cid) (stortor.Block, error) {
			if id.Equals(identifier) {
				return block, nil
			}
			return repository.Get(id)
		}
		size, err := unixfs.FileSize(identifier, get)
		if err != nil || size > math.MaxInt64 {
			removeCacheHeaders(response)
			http.Error(response, "content unavailable", 500)
			return
		}
		response.Header().Set("Accept-Ranges", "bytes")
		for _, candidate := range strings.Split(request.Header.Get("If-None-Match"), ",") {
			candidate = strings.TrimSpace(candidate)
			if candidate == "*" || strings.TrimPrefix(candidate, "W/") == etag {
				response.WriteHeader(http.StatusNotModified)
				return
			}
		}
		start, end := int64(0), int64(size)-1
		if rangeHeader := request.Header.Get("Range"); request.Method == "GET" && rangeHeader != "" && (request.Header.Get("If-Range") == "" || request.Header.Get("If-Range") == etag) {
			start, end, err = parseSingleRange(rangeHeader, int64(size))
			if err != nil {
				removeCacheHeaders(response)
				response.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
				http.Error(response, "invalid range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			response.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		}
		response.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		if rangeHeader := response.Header().Get("Content-Range"); rangeHeader != "" {
			response.WriteHeader(http.StatusPartialContent)
		}
		if request.Method == "HEAD" {
			return
		}
		stream := &rangeWriter{destination: response, skip: uint64(start), remaining: uint64(end - start + 1), stopAtEnd: response.Header().Get("Content-Range") != ""}
		if err := unixfs.WriteFile(identifier, get, stream); err != nil && !errors.Is(err, errRangeComplete) {
			return
		}
	})
}

func parseSingleRange(header string, size int64) (int64, int64, error) {
	if size <= 0 || !strings.HasPrefix(header, "bytes=") {
		return 0, 0, errors.New("unsupported range")
	}
	value := strings.TrimPrefix(header, "bytes=")
	if strings.Contains(value, ",") {
		return 0, 0, errors.New("multiple ranges unsupported")
	}
	parts := strings.SplitN(value, "-", 2)
	if len(parts) != 2 {
		return 0, 0, errors.New("malformed range")
	}
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, errors.New("malformed suffix range")
		}
		if suffix > size {
			suffix = size
		}
		return size - suffix, size - 1, nil
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, errors.New("range start outside content")
	}
	end := size - 1
	if parts[1] != "" {
		end, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || end < start {
			return 0, 0, errors.New("malformed range end")
		}
		if end >= size {
			end = size - 1
		}
	}
	return start, end, nil
}

var errRangeComplete = errors.New("requested range was written")

type rangeWriter struct {
	stopAtEnd       bool
	destination     io.Writer
	skip, remaining uint64
}

func (writer *rangeWriter) Write(data []byte) (int, error) {
	original := len(data)
	if writer.skip >= uint64(len(data)) {
		writer.skip -= uint64(len(data))
		return original, nil
	}
	data = data[writer.skip:]
	writer.skip = 0
	if uint64(len(data)) > writer.remaining {
		data = data[:writer.remaining]
	}
	if len(data) == 0 {
		return original, nil
	}
	written, err := writer.destination.Write(data)
	writer.remaining -= uint64(written)
	if err != nil {
		return original, err
	}
	if written != len(data) {
		return original, io.ErrShortWrite
	}
	if writer.stopAtEnd && writer.remaining == 0 {
		return original, errRangeComplete
	}
	return original, nil
}

func removeCacheHeaders(response http.ResponseWriter) {
	response.Header().Del("ETag")
	response.Header().Del("Cache-Control")
}
