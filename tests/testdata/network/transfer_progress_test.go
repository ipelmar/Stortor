package network

import (
	"context"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
	"testing"
)

func TestCachedBlocksCountOnceAcrossProviderRetries(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("cached"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(nil, store)
	job := &transferJob{}
	for i := 0; i < 2; i++ {
		if err := manager.fetchDAG(context.Background(), job, block.CID, relaytor.Provider{}, map[string]bool{}); err != nil {
			t.Fatal(err)
		}
	}
	progress := job.progress
	if progress.BlocksComplete != 1 || progress.BlocksTotal != 1 || progress.BytesComplete != int64(len(block.Data)) || progress.BytesTotal != progress.BytesComplete {
		t.Fatalf("%+v", progress)
	}
}
func TestCanceledTraversalDoesNotCountCachedBlocks(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(nil, store)
	job := &transferJob{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := manager.fetchDAG(ctx, job, cid.Undef, relaytor.Provider{}, map[string]bool{}); err != context.Canceled {
		t.Fatalf("%v", err)
	}
	if job.progress.BlocksComplete != 0 {
		t.Fatal("counted canceled work")
	}
}

func TestCanceledLookupLeavesTerminalProgress(t *testing.T) {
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id := stortor.NewBlock([]byte("cancel")).CID
	if _, err := manager.Start(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	<-client.entered
	cancel()
	close(client.release)
	<-manager.jobs[id.String()].done
	progress, _ := manager.Get(id.String())
	if progress.State != TransferPaused {
		t.Fatalf("state=%s", progress.State)
	}
}
