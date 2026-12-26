package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
)

func TestDaemonLocalAPILifecycle(t *testing.T) {
	repositoryDirectory := t.TempDir()
	repository, err := bettoripfs.OpenFileStore(repositoryDirectory)
	if err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(repositoryDirectory, "control", "api.sock")
	server := &Server{Repository: repository, RepositoryDirectory: repositoryDirectory, BettorSocketPath: filepath.Join(repositoryDirectory, "missing-bettor.sock"), GatewayAddress: "127.0.0.1:0"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	completed := make(chan error, 1)
	go func() { completed <- server.Serve(ctx, socketPath) }()
	client := Client(socketPath)
	var response *http.Response
	for attempt := 0; attempt < 50; attempt++ {
		response, err = Request(client, "GET", "/v1/status", nil)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	response, err = Request(client, "POST", "/v1/files", bytes.NewReader([]byte("local daemon API")))
	if err != nil {
		t.Fatal(err)
	}
	var imported struct {
		CID string `json:"cid"`
	}
	if err := json.NewDecoder(response.Body).Decode(&imported); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if imported.CID == "" {
		t.Fatal("missing CID")
	}
	response, err = Request(client, "PUT", "/v1/pins/"+imported.CID, nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	response, err = Request(client, "GET", "/v1/files/"+imported.CID, nil)
	if err != nil {
		t.Fatal(err)
	}
	content, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || string(content) != "local daemon API" {
		t.Fatalf("%q %v", content, err)
	}
	response, err = Request(client, "POST", "/v1/stop", nil)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	select {
	case err := <-completed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop")
	}
	if _, err := os.Lstat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("socket remains: %v", err)
	}
}
