package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/gateway"
	"github.com/ipelmar/stortor/src/naming"
	"github.com/ipelmar/stortor/src/network"
	"github.com/ipelmar/stortor/src/retention"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

const MaximumUploadBytes = 64 << 20

// Server exposes a versioned API only on an owner-accessible Unix socket.
type Server struct {
	Repository          *stortor.FileStore
	RepositoryDirectory string
	BettorSocketPath    string
	GatewayAddress      string
	stop                context.CancelFunc
	transferManager     *network.TransferManager
	transferMutex       sync.Mutex
	transferContext     context.Context
}

func (server *Server) node() (*network.Node, error) {
	return network.New(relaytor.NewClient(server.BettorSocketPath), server.Repository)
}

func (server *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", server.status)
	mux.HandleFunc("GET /v1/storage", server.storageQuota)
	mux.HandleFunc("PUT /v1/storage", server.storageQuota)
	mux.HandleFunc("POST /v1/files", server.addFile)
	mux.HandleFunc("GET /v1/files/{cid}", server.readFile)
	mux.HandleFunc("POST /v1/fetch", server.fetch)
	mux.HandleFunc("POST /v1/import", server.importLocalPath)
	mux.HandleFunc("HEAD /v1/blocks/{cid}", server.hasBlock)
	mux.HandleFunc("GET /v1/directories/{cid}", server.directoryLinks)
	mux.HandleFunc("GET /v1/providers/{cid}", server.findProviders)
	mux.HandleFunc("POST /v1/replication", server.replicate)
	mux.HandleFunc("GET /v1/replicas/{cid}", server.listReplicas)
	mux.HandleFunc("GET /v1/transfers/{cid}", server.transferStatus)
	mux.HandleFunc("DELETE /v1/transfers/{cid}", server.pauseTransfer)
	mux.HandleFunc("POST /v1/announce", server.announce)
	mux.HandleFunc("GET /v1/pins", server.listPins)
	mux.HandleFunc("PUT /v1/pins/{cid}", server.pin)
	mux.HandleFunc("DELETE /v1/pins/{cid}", server.unpin)
	mux.HandleFunc("POST /v1/names", server.publishName)
	mux.HandleFunc("POST /v1/names/resolve", server.resolveName)
	mux.HandleFunc("POST /v1/stop", server.stopDaemon)
	return mux
}

func (server *Server) Serve(contextToServe context.Context, socketPath string) error {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0700); err != nil {
		return err
	}
	if _, err := os.Lstat(socketPath); err == nil {
		return errors.New("daemon socket already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return err
	}
	defer listener.Close()
	defer os.Remove(socketPath)
	if err := os.Chmod(socketPath, 0600); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(contextToServe)
	server.stop = cancel
	server.transferContext = ctx
	defer cancel()
	httpServer := &http.Server{Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	gatewayAddress := server.GatewayAddress
	if gatewayAddress == "" {
		gatewayAddress = "127.0.0.1:8080"
	}
	gatewayListener, err := net.Listen("tcp", gatewayAddress)
	if err != nil {
		return fmt.Errorf("start local gateway: %w", err)
	}
	defer gatewayListener.Close()
	gatewayServer := &http.Server{Handler: gateway.NewHandler(server.Repository), ReadHeaderTimeout: 5 * time.Second}
	go server.maintainRelaytor(ctx)
	go server.maintainTransfers(ctx)
	go func() { _ = gatewayServer.Serve(gatewayListener) }()
	go func() {
		<-ctx.Done()
		shutdown, release := context.WithTimeout(context.Background(), 5*time.Second)
		defer release()
		_ = httpServer.Shutdown(shutdown)
		_ = gatewayServer.Shutdown(shutdown)
	}()
	err = httpServer.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (server *Server) maintainRelaytor(ctx context.Context) {
	for ctx.Err() == nil {
		activeNode, err := server.node()
		if err == nil {
			_ = activeNode.Serve(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (server *Server) replicate(response http.ResponseWriter, request *http.Request) {
	var input fetchRequest
	if json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input) != nil {
		http.Error(response, "invalid request", 400)
		return
	}
	identifier, err := cid.Decode(input.CID)
	if err != nil || strings.TrimSpace(input.BettorPeerID) == "" {
		http.Error(response, "CID and Bettor peer ID required", 400)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	if err := activeNode.Replicate(request.Context(), identifier, input.BettorPeerID); err != nil {
		http.Error(response, err.Error(), 502)
		return
	}
	writeJSON(response, 200, map[string]string{"replicated": identifier.String(), "source_bettor_peer_id": input.BettorPeerID})
}

func (server *Server) listReplicas(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	statuses, err := activeNode.ListReplicas(request.Context(), identifier)
	if err != nil {
		http.Error(response, err.Error(), 502)
		return
	}
	writeJSON(response, 200, map[string]any{"cid": identifier.String(), "replicas": statuses})
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(value)
}

func (server *Server) status(response http.ResponseWriter, request *http.Request) {
	status, err := relaytor.NewClient(server.BettorSocketPath).Status(request.Context())
	if err != nil {
		writeJSON(response, 200, map[string]any{"api_version": 1, "directory_api": true, "bettor_ready": false, "error": err.Error()})
		return
	}
	writeJSON(response, 200, map[string]any{"api_version": 1, "directory_api": true, "bettor_ready": status.Ready, "bettor_peer_id": status.BettorID})
}

func (server *Server) addFile(response http.ResponseWriter, request *http.Request) {
	limitedReader := http.MaxBytesReader(response, request.Body, MaximumUploadBytes)
	identifier, err := unixfs.ImportReader(limitedReader, server.Repository.Put)
	if err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			http.Error(response, "upload exceeds 64 MiB", http.StatusRequestEntityTooLarge)
		case errors.Is(err, stortor.ErrQuotaExceeded):
			http.Error(response, err.Error(), http.StatusInsufficientStorage)
		default:
			http.Error(response, err.Error(), 500)
		}
		return
	}
	if activeNode, nodeError := server.node(); nodeError == nil {
		_ = activeNode.Announce(request.Context(), identifier)
	}
	writeJSON(response, 201, map[string]string{"cid": identifier.String()})
}

func (server *Server) announce(response http.ResponseWriter, request *http.Request) {
	var input struct {
		CID string `json:"cid"`
	}
	if json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input) != nil {
		http.Error(response, "invalid request", 400)
		return
	}
	identifier, err := cid.Decode(input.CID)
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	if _, err := server.Repository.Get(identifier); err != nil {
		http.Error(response, "block unavailable", 404)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	if err := activeNode.Announce(request.Context(), identifier); err != nil {
		http.Error(response, err.Error(), 502)
		return
	}
	writeJSON(response, 200, map[string]string{"announced": identifier.String()})
}

func (server *Server) readFile(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	root, err := server.Repository.Get(identifier)
	if err != nil {
		http.Error(response, "file unavailable", 404)
		return
	}
	get := func(id cid.Cid) (stortor.Block, error) {
		if id.Equals(identifier) {
			return root, nil
		}
		return server.Repository.Get(id)
	}
	size, err := unixfs.FileSize(identifier, get)
	if err != nil {
		http.Error(response, "file unavailable", 404)
		return
	}
	// Clients that can fetch missing content may request a check before any bytes are written.
	if request.URL.Query().Get("complete") == "true" {
		if _, err := retention.ReachableBlocks(identifier, server.Repository); err != nil {
			http.Error(response, "file blocks unavailable", http.StatusNotFound)
			return
		}
	}
	response.Header().Set("Content-Type", "application/octet-stream")
	response.Header().Set("Content-Length", strconv.FormatUint(size, 10))
	if err := unixfs.WriteFile(identifier, get, response); err != nil {
		// A partially sent body cannot be replaced with an HTTP error.
		panic(http.ErrAbortHandler)
	}
}

type fetchRequest struct {
	CID          string `json:"cid"`
	BettorPeerID string `json:"bettor_peer_id"`
}

func (server *Server) fetch(response http.ResponseWriter, request *http.Request) {
	var input fetchRequest
	if json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input) != nil {
		http.Error(response, "invalid request", 400)
		return
	}
	identifier, err := cid.Decode(input.CID)
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	manager, err := server.transfers(activeNode)
	if err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	progress, err := manager.Start(server.transferParent(), identifier, input.BettorPeerID)
	if err != nil && progress.State != network.TransferRunning && progress.State != network.TransferQueued {
		http.Error(response, err.Error(), 409)
		return
	}
	writeJSON(response, http.StatusAccepted, progress)
}

func (server *Server) transfers(activeNode *network.Node) (*network.TransferManager, error) {
	server.transferMutex.Lock()
	defer server.transferMutex.Unlock()
	if server.transferManager == nil {
		manager := network.NewTransferManager(activeNode, server.Repository)
		if err := manager.Restore(server.transferParent()); err != nil {
			return nil, err
		}
		server.transferManager = manager
	}
	return server.transferManager, nil
}

func (server *Server) transferStatus(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	server.transferMutex.Lock()
	manager := server.transferManager
	server.transferMutex.Unlock()
	if manager == nil {
		http.NotFound(response, request)
		return
	}
	progress, ok := manager.Get(identifier.String())
	if !ok {
		http.NotFound(response, request)
		return
	}
	writeJSON(response, 200, progress)
}

func (server *Server) pauseTransfer(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	server.transferMutex.Lock()
	manager := server.transferManager
	server.transferMutex.Unlock()
	if manager == nil || !manager.Pause(identifier.String()) {
		http.Error(response, "transfer is not active", 409)
		return
	}
	writeJSON(response, 200, map[string]string{"status": "paused", "cid": identifier.String()})
}

func (server *Server) listPins(response http.ResponseWriter, request *http.Request) {
	entries, err := os.ReadDir(filepath.Join(server.RepositoryDirectory, "pins"))
	if err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	pins := make([]string, 0, len(entries))
	for _, entry := range entries {
		pins = append(pins, entry.Name())
	}
	writeJSON(response, 200, map[string]any{"pins": pins})
}

func (server *Server) pin(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	if _, err := retention.ReachableBlocks(identifier, server.Repository); err != nil {
		http.Error(response, err.Error(), 404)
		return
	}
	if err := server.Repository.Pin(identifier); err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	writeJSON(response, 200, map[string]string{"pinned": identifier.String()})
}

func (server *Server) unpin(response http.ResponseWriter, request *http.Request) {
	identifier, err := cid.Decode(request.PathValue("cid"))
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	if err := server.Repository.Unpin(identifier); err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	writeJSON(response, 200, map[string]string{"unpinned": identifier.String()})
}

func (server *Server) publishName(response http.ResponseWriter, request *http.Request) {
	var input struct {
		CID string `json:"cid"`
	}
	if json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input) != nil {
		http.Error(response, "invalid request", 400)
		return
	}
	identifier, err := cid.Decode(input.CID)
	if err != nil {
		http.Error(response, "invalid CID", 400)
		return
	}
	if _, err := retention.ReachableBlocks(identifier, server.Repository); err != nil {
		http.Error(response, err.Error(), 404)
		return
	}
	if err := server.Repository.Pin(identifier); err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	name, err := naming.Publish(server.RepositoryDirectory, identifier)
	if err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	if activeNode, err := server.node(); err == nil {
		_ = activeNode.AnnouncePublishedNames(request.Context())
	}
	writeJSON(response, 201, map[string]string{"name": name, "value": "/ipfs/" + identifier.String()})
}

func (server *Server) resolveName(response http.ResponseWriter, request *http.Request) {
	var input struct {
		Name         string `json:"name"`
		BettorPeerID string `json:"bettor_peer_id"`
	}
	if json.NewDecoder(io.LimitReader(request.Body, 4096)).Decode(&input) != nil {
		http.Error(response, "invalid request", 400)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	value, err := activeNode.ResolveName(request.Context(), input.Name, input.BettorPeerID)
	if err != nil {
		http.Error(response, err.Error(), 502)
		return
	}
	writeJSON(response, 200, map[string]string{"value": value})
}

func (server *Server) stopDaemon(response http.ResponseWriter, request *http.Request) {
	writeJSON(response, 200, map[string]string{"status": "stopping"})
	if server.stop != nil {
		go server.stop()
	}
}

func SocketPath(repositoryDirectory string) string {
	return filepath.Join(repositoryDirectory, "control", "stortor.sock")
}

func Client(socketPath string) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}}, Timeout: 15 * time.Minute}
}

func Request(client *http.Client, method, path string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequest(method, "http://stortor.local"+path, body)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 400 {
		defer response.Body.Close()
		message, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		return nil, fmt.Errorf("daemon API %s: %s", response.Status, strings.TrimSpace(string(message)))
	}
	return response, nil
}
