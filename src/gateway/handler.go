// Package gateway serves locally stored UnixFS content over a loopback HTTP API.
package gateway

import (
	"bytes"
	"encoding/json"
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/unixfs"
	"github.com/ipfs/go-cid"
	"net/http"
	"strings"
	"time"
)

type BlockReader interface {
	Get(cid.Cid) (bettoripfs.Block, error)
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
		content, err := unixfs.ReadFile(identifier, repository.Get)
		if err != nil {
			http.Error(response, "content unavailable", 500)
			return
		}
		response.Header().Set("ETag", `"`+identifier.String()+`"`)
		response.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		http.ServeContent(response, request, components[len(components)-1], time.Time{}, bytes.NewReader(content))
	})
}
