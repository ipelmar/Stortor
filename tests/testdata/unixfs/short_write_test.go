package unixfs

import (
	"errors"
	stortor "github.com/ipelmar/stortor/src"
	"io"
	"testing"
)

type shortContentWriter struct{}

func (shortContentWriter) Write(data []byte) (int, error) { return len(data) - 1, nil }
func TestFileWriteRejectsTruncatedOutput(t *testing.T) {
	store := stortor.NewMemoryStore()
	root, blocks, err := ImportFile([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range blocks {
		if err := store.Put(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteFile(root, store.Get, shortContentWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("inline: %v", err)
	}
	raw := stortor.NewBlock([]byte("hello"))
	_ = store.Put(raw)
	if err := WriteFile(raw.CID, store.Get, shortContentWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("raw: %v", err)
	}
}
