package network

import (
	"context"
	"errors"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"testing"
	"time"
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

func TestPauseStopsAutomaticRetryAfterProviderFailure(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(&fakeRelaytorClient{lookupErr: errors.New("provider temporarily offline")}, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	id := stortor.NewBlock([]byte("offline transfer")).CID
	if _, err := manager.Start(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	job := manager.jobs[id.String()]
	select {
	case <-job.done:
	case <-time.After(time.Second):
		t.Fatal("transfer did not finish its attempt")
	}
	if !manager.Pause(id.String()) {
		t.Fatal("failed job could not be paused while awaiting retry")
	}
	if _, err := manager.start(context.Background(), id, "", job); err == nil {
		t.Fatal("a retry selected before pause was started")
	}
	manager.RetryInterrupted(context.Background())
	reopened := NewTransferManager(node, store)
	if err := reopened.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	progress, _ := reopened.Get(id.String())
	if progress.State != TransferPaused {
		t.Fatalf("restored state %s", progress.State)
	}
}
