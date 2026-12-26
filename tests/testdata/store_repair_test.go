package stortor_test

import (
	"bytes"
	stortor "github.com/ipelmar/stortor/src"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifiedPutRepairsCorruptedDiskBlock(t *testing.T) {
	root := t.TempDir()
	store, err := stortor.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("verified content"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "blocks", block.CID.String()), []byte("corrupted"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(block.CID); err == nil {
		t.Fatal("corruption not detected")
	}
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(block.CID)
	if err != nil || !bytes.Equal(got.Data, block.Data) {
		t.Fatalf("%v %q", err, got.Data)
	}
}
