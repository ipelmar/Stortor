package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

func (server *Server) importLocalPath(response http.ResponseWriter, request *http.Request) {
	var input struct {
		Path string `json:"path"`
		Pin  bool   `json:"pin"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(response, request.Body, 16<<10)).Decode(&input); err != nil || !filepath.IsAbs(input.Path) {
		http.Error(response, "an absolute local path is required", http.StatusBadRequest)
		return
	}
	repository := importRepository{ctx: request.Context(), FileStore: server.Repository}
	identifier, err := unixfs.ImportFilesystemPath(input.Path, repository)
	if err != nil {
		status := http.StatusUnprocessableEntity
		if errors.Is(err, stortor.ErrQuotaExceeded) {
			status = http.StatusInsufficientStorage
		}
		http.Error(response, err.Error(), status)
		return
	}
	if input.Pin {
		if err := server.Repository.Pin(identifier); err != nil {
			http.Error(response, err.Error(), http.StatusInternalServerError)
			return
		}
		announce, cancel := context.WithTimeout(request.Context(), 5*time.Second)
		if node, err := server.node(); err == nil {
			_ = node.Announce(announce, identifier)
		}
		cancel()
	}
	writeJSON(response, http.StatusCreated, map[string]string{"cid": identifier.String()})
}

type importRepository struct {
	ctx context.Context
	*stortor.FileStore
}

func (repository importRepository) Put(block stortor.Block) error {
	if err := repository.ctx.Err(); err != nil {
		return err
	}
	return repository.FileStore.Put(block)
}

func (server *Server) hasBlock(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		response.WriteHeader(http.StatusBadRequest)
		return
	}
	if _, err := server.Repository.Get(identifier); err != nil {
		response.WriteHeader(http.StatusNotFound)
		return
	}
	response.WriteHeader(http.StatusNoContent)
}

func (server *Server) directoryLinks(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", http.StatusBadRequest)
		return
	}
	block, err := server.Repository.Get(identifier)
	if err != nil {
		http.Error(response, "directory unavailable", http.StatusNotFound)
		return
	}
	node, err := unixfs.DecodeFileNode(block.Data)
	if identifier.Type() != cid.DagProtobuf || err != nil || !node.IsDirectory {
		http.Error(response, "CID is not a UnixFS directory", http.StatusUnprocessableEntity)
		return
	}
	links := make(map[string]string, len(node.Links))
	for _, link := range node.Links {
		links[link.Name] = link.CID.String()
	}
	writeJSON(response, http.StatusOK, links)
}

func (server *Server) findProviders(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", http.StatusBadRequest)
		return
	}
	providers, err := relaytor.NewClient(server.BettorSocketPath).FindProviders(request.Context(), identifier.String())
	if err != nil && !errors.Is(err, relaytor.ErrNoProvidersFound) {
		http.Error(response, err.Error(), http.StatusBadGateway)
		return
	}
	identifiers := make([]string, 0, len(providers))
	for _, provider := range providers {
		identifiers = append(identifiers, provider.BettorPeerID)
	}
	writeJSON(response, http.StatusOK, identifiers)
}
