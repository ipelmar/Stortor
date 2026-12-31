package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	stortor "github.com/ipelmar/stortor/src"
)

func TestDaemonLocalAPILifecycle(t *testing.T) {
	repositoryDirectory := t.TempDir()
	repository, err := stortor.OpenFileStore(repositoryDirectory)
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

func TestDaemonReportsQuotaAndRangeIndependentFileLength(t *testing.T) {
	root := t.TempDir()
	repository, err := stortor.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.SetQuota(1); err != nil {
		t.Fatal(err)
	}
	server := &Server{Repository: repository, RepositoryDirectory: root, BettorSocketPath: filepath.Join(root, "missing.sock")}
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest("POST", "/v1/files", strings.NewReader("over quota")))
	if response.Code != http.StatusInsufficientStorage {
		t.Fatalf("quota response %d", response.Code)
	}
	if err := repository.SetQuota(0); err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("stored file"))
	if err := repository.Put(block); err != nil {
		t.Fatal(err)
	}
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/v1/files/"+block.CID.String(), nil))
	if response.Result().ContentLength != int64(len(block.Data)) || response.Body.String() != "stored file" {
		t.Fatal(response.Result().ContentLength, response.Body.String())
	}
}

type zeroByteSource struct{}

func (zeroByteSource) Read(data []byte) (int, error) { clear(data); return len(data), nil }

func TestOversizedUploadDoesNotCommitRoot(t *testing.T) {
	root := t.TempDir()
	repository, err := stortor.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{Repository: repository, RepositoryDirectory: root, BettorSocketPath: filepath.Join(root, "missing.sock")}
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest("POST", "/v1/files", io.LimitReader(zeroByteSource{}, MaximumUploadBytes+1)))
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("response=%d body=%q", response.Code, response.Body.String())
	}
	blocks, err := repository.ListBlocks()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range blocks {
		if id.Type() != cid.Raw {
			t.Fatalf("rejected upload committed a DAG root: %s", id)
		}
	}
}
