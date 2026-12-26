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
	"strings"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/gateway"
	"github.com/ipelmar/bettor-ipfs/src/naming"
	"github.com/ipelmar/bettor-ipfs/src/network"
	"github.com/ipelmar/bettor-ipfs/src/retention"
	"github.com/ipelmar/bettor-ipfs/src/unixfs"
	"github.com/ipfs/go-cid"
)

const MaximumUploadBytes = 64 << 20

// Server exposes a versioned API only on an owner-accessible Unix socket.
type Server struct {
	Repository          *bettoripfs.FileStore
	RepositoryDirectory string
	BettorSocketPath    string
	GatewayAddress      string
	stop                context.CancelFunc
}

func (server *Server) node() (*network.Node, error) {
	return network.New(relaytor.NewClient(server.BettorSocketPath), server.Repository)
}

func (server *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", server.status)
	mux.HandleFunc("POST /v1/files", server.addFile)
	mux.HandleFunc("GET /v1/files/{cid}", server.readFile)
	mux.HandleFunc("POST /v1/fetch", server.fetch)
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
			_ = activeNode.AnnounceAll(ctx)
			_ = activeNode.Serve(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(value)
}

func (server *Server) status(response http.ResponseWriter, request *http.Request) {
	status, err := relaytor.NewClient(server.BettorSocketPath).Status(request.Context())
	if err != nil {
		writeJSON(response, 200, map[string]any{"api_version": 1, "bettor_ready": false, "error": err.Error()})
		return
	}
	writeJSON(response, 200, map[string]any{"api_version": 1, "bettor_ready": status.Ready, "bettor_peer_id": status.BettorID})
}

func (server *Server) addFile(response http.ResponseWriter, request *http.Request) {
	data, err := io.ReadAll(io.LimitReader(request.Body, MaximumUploadBytes+1))
	if err != nil || len(data) > MaximumUploadBytes {
		http.Error(response, "upload exceeds 64 MiB", http.StatusRequestEntityTooLarge)
		return
	}
	identifier, blocks, err := unixfs.ImportFile(data)
	if err != nil {
		http.Error(response, err.Error(), 500)
		return
	}
	for _, block := range blocks {
		if err := server.Repository.Put(block); err != nil {
			http.Error(response, err.Error(), 500)
			return
		}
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
	data, err := unixfs.ReadFile(identifier, server.Repository.Get)
	if err != nil {
		http.Error(response, "file unavailable", 404)
		return
	}
	response.Header().Set("Content-Type", "application/octet-stream")
	_, _ = response.Write(data)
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
	if err != nil || strings.TrimSpace(input.BettorPeerID) == "" {
		http.Error(response, "CID and Bettor peer ID required", 400)
		return
	}
	activeNode, err := server.node()
	if err != nil {
		http.Error(response, err.Error(), 503)
		return
	}
	if err := activeNode.FetchRecursive(request.Context(), identifier, input.BettorPeerID); err != nil {
		http.Error(response, err.Error(), 502)
		return
	}
	writeJSON(response, 200, map[string]string{"cid": identifier.String()})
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
	return filepath.Join(repositoryDirectory, "control", "bettor-ipfs.sock")
}

func Client(socketPath string) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}}, Timeout: 15 * time.Minute}
}

func Request(client *http.Client, method, path string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequest(method, "http://bettor-ipfs.local"+path, body)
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
