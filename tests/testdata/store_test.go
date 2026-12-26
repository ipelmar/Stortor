package stortor_test

import (
	"bytes"
	"testing"

	stortor "github.com/ipelmar/stortor/src"
)

func TestFileStorePersistsVerifiedBlocksAndPins(t *testing.T) {
	root := t.TempDir()
	store, err := stortor.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("stored over Bettor"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	if err := store.Pin(block.CID); err != nil {
		t.Fatal(err)
	}

	reopened, err := stortor.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := reopened.Get(block.CID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(loaded.Data, block.Data) {
		t.Fatalf("loaded %q, want %q", loaded.Data, block.Data)
	}
	pinned, err := reopened.IsPinned(block.CID)
	if err != nil || !pinned {
		t.Fatalf("IsPinned before unpin: pinned=%t err=%v", pinned, err)
	}
	identifiers, err := reopened.ListBlocks()
	if err != nil || len(identifiers) != 1 || !identifiers[0].Equals(block.CID) {
		t.Fatalf("listed %v, error %v", identifiers, err)
	}
	if err := reopened.Unpin(block.CID); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Unpin(block.CID); err != nil {
		t.Fatalf("unpin should be idempotent: %v", err)
	}
	pinned, err = reopened.IsPinned(block.CID)
	if err != nil || pinned {
		t.Fatalf("IsPinned after unpin: pinned=%t err=%v", pinned, err)
	}
}

func TestFileStoreRejectsTamperedBlock(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("valid"))
	block.Data[0] ^= 0xff
	if err := store.Put(block); err == nil {
		t.Fatal("accepted content that does not match its CID")
	}
}
