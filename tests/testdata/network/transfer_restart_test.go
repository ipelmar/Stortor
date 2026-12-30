package network

import (
	"context"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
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
