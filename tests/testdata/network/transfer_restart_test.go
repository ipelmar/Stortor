package network

import (
	"context"
	"errors"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRestoreResumesActiveAndPreservesPaused(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	active := stortor.NewBlock([]byte("active"))
	paused := stortor.NewBlock([]byte("paused"))
	if err = store.Put(active); err != nil {
		t.Fatal(err)
	}
	for _, saved := range []savedTransfer{{Progress: TransferProgress{CID: active.CID.String(), State: TransferRunning}, Preferred: "peer", Resume: true}, {Progress: TransferProgress{CID: paused.CID.String(), State: TransferPaused}}} {
		if err = stortor.WriteRepositoryJSON(filepath.Join(store.Directory(), "transfers", saved.Progress.CID+".json"), saved); err != nil {
			t.Fatal(err)
		}
	}
	client := &fakeRelaytorClient{providers: []relaytor.Provider{{BettorPeerID: "peer"}}}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	if err = manager.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-manager.jobs[active.CID.String()].done:
	case <-time.After(3 * time.Second):
		t.Fatal("resume did not finish")
	}
	progress, _ := manager.Get(active.CID.String())
	if progress.State != TransferComplete || progress.BlocksComplete != 1 {
		t.Fatal(progress)
	}
	progress, _ = manager.Get(paused.CID.String())
	if progress.State != TransferPaused {
		t.Fatal(progress)
	}
	reopened := NewTransferManager(node, store)
	if err = reopened.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	progress, _ = reopened.Get(active.CID.String())
	if progress.State != TransferComplete {
		t.Fatal(progress)
	}
}

func TestTransferFallsBackWhenPreferredProviderDisappears(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("cached root"))
	if err = store.Put(block); err != nil {
		t.Fatal(err)
	}
	node, err := New(&fakeRelaytorClient{providers: []relaytor.Provider{{BettorPeerID: "available"}}}, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	if _, err = manager.Start(context.Background(), block.CID, "gone"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-manager.jobs[block.CID.String()].done:
	case <-time.After(3 * time.Second):
		t.Fatal("transfer did not finish")
	}
	progress, _ := manager.Get(block.CID.String())
	if progress.State != TransferComplete || len(progress.ProviderBettorIDs) != 1 || progress.ProviderBettorIDs[0] != "available" {
		t.Fatalf("transfer did not fall back: %+v", progress)
	}
}

func TestCorruptJournalDoesNotStartPartiallyRestoredJobs(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id := stortor.NewBlock([]byte("needs provider")).CID
	directory := filepath.Join(store.Directory(), "transfers")
	saved := savedTransfer{Progress: TransferProgress{CID: id.String(), State: TransferRunning}, Resume: true}
	if err := stortor.WriteRepositoryJSON(filepath.Join(directory, id.String()+".json"), saved); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "zzz.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	node, err := New(&fakeRelaytorClient{}, store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := NewTransferManager(node, store)
	if err := manager.Restore(ctx); err == nil {
		t.Fatal("corrupt journal was accepted")
	}
	if _, exists := manager.Get(id.String()); exists {
		t.Fatal("restore started a job before validating all records")
	}
}

func TestCompleteCachedDAGFinishesWithProviderDirectoryOffline(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("available offline"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	node, err := New(&fakeRelaytorClient{lookupErr: errors.New("directory offline")}, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	if _, err := manager.Start(context.Background(), block.CID, "offline"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-manager.jobs[block.CID.String()].done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cached transfer")
	}
	progress, _ := manager.Get(block.CID.String())
	if progress.State != TransferComplete || progress.BlocksComplete != 1 {
		t.Fatal(progress)
	}
}
