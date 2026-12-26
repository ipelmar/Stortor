package stortor_test

import (
	"bytes"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
	"testing"
)

func TestMemoryStoreVerifiesAndCopiesBlocks(t *testing.T) {
	store := stortor.NewMemoryStore()
	input := []byte{0, 255, 10}
	block := stortor.NewBlock(input)
	if block.CID.Version() != 1 || block.CID.Type() != cid.Raw {
		t.Fatal("block is not CIDv1 raw")
	}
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
