package bettoripfs_test

import (
	"bytes"
	"testing"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
)

func TestFileStorePersistsVerifiedBlocksAndPins(t *testing.T) {
	root := t.TempDir()
	store, err := bettoripfs.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	block := bettoripfs.NewBlock([]byte("stored over Bettor"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	if err := store.Pin(block.CID); err != nil {
		t.Fatal(err)
	}

	reopened, err := bettoripfs.OpenFileStore(root)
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
}

func TestFileStoreRejectsTamperedBlock(t *testing.T) {
	store, err := bettoripfs.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := bettoripfs.NewBlock([]byte("valid"))
	block.Data[0] ^= 0xff
	if err := store.Put(block); err == nil {
		t.Fatal("accepted content that does not match its CID")
	}
}
