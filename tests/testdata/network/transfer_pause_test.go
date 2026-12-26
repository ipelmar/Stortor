package network

import (
	"context"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"testing"
)

type delayedProviders struct {
	fakeRelaytorClient
	entered chan struct{}
	release chan struct{}
}

func (c *delayedProviders) FindProviders(context.Context, string) ([]relaytor.Provider, error) {
	close(c.entered)
	<-c.release
	return []relaytor.Provider{{BettorPeerID: "peer"}}, nil
}
func TestPauseSurvivesDelayedProviderLookup(t *testing.T) {
	client := &delayedProviders{entered: make(chan struct{}), release: make(chan struct{})}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	id := stortor.NewBlock([]byte("data")).CID
	if _, err := manager.Start(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	<-client.entered
	if !manager.Pause(id.String()) {
		t.Fatal("pause failed")
	}
	close(client.release)
	<-manager.jobs[id.String()].done
	progress, _ := manager.Get(id.String())
	if progress.State != TransferPaused {
		t.Fatalf("state: %s", progress.State)
	}
}
