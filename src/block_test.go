package bettoripfs

import (
	"bytes"
	"testing"
)

func TestMemoryStoreVerifiesAndCopiesBlocks(t *testing.T) {
	store := NewMemoryStore()
	input := []byte{0, 255, 10}
	block := NewBlock(input)
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	input[0] = 1
	got, err := store.Get(block.CID)
	if err != nil || !bytes.Equal(got.Data, []byte{0, 255, 10}) {
		t.Fatalf("got %v, %v", got, err)
	}
	block.Data[0] = 4
	if err := store.Put(block); err == nil {
		t.Fatal("accepted modified block")
	}
}
