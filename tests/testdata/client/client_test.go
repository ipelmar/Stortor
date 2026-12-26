package client

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/daemon"
)

func TestGoClientUsesDaemonUnixAPI(t *testing.T) {
	repositoryDirectory := t.TempDir()
	repository, err := bettoripfs.OpenFileStore(repositoryDirectory)
	if err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(repositoryDirectory, "control", "api.sock")
	server := &daemon.Server{Repository: repository, RepositoryDirectory: repositoryDirectory, BettorSocketPath: filepath.Join(repositoryDirectory, "missing.sock"), GatewayAddress: "127.0.0.1:0"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(ctx, socketPath) }()
	api := New(socketPath)
	for attempt := 0; attempt < 50; attempt++ {
		if _, err := api.Status(ctx); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	identifier, err := api.AddFile(ctx, strings.NewReader("Go SDK content"))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.Pin(ctx, identifier); err != nil {
		t.Fatal(err)
	}
	reader, err := api.ReadFile(ctx, identifier)
	if err != nil {
		t.Fatal(err)
	}
	content, err := io.ReadAll(reader)
	reader.Close()
	if err != nil || string(content) != "Go SDK content" {
		t.Fatalf("content %q: %v", content, err)
	}
	if err := api.Unpin(ctx, identifier); err != nil {
		t.Fatal(err)
	}
	if err := api.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop")
	}
}
