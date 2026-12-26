package retention

import (
	"bytes"
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/unixfs"
	"testing"
)

func TestCollectionPreservesPinnedDescendants(t *testing.T) {
	directory := t.TempDir()
	repository, err := bettoripfs.OpenFileStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	root, blocks, err := unixfs.ImportFile(bytes.Repeat([]byte("retained"), 100000))
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range blocks {
		if err := repository.Put(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := repository.Pin(root); err != nil {
		t.Fatal(err)
	}
	orphan := bettoripfs.NewBlock([]byte("orphan"))
	if err := repository.Put(orphan); err != nil {
		t.Fatal(err)
	}
	removed, err := Collect(directory, repository, true)
	if err != nil || len(removed) != 1 {
		t.Fatalf("%v %v", removed, err)
	}
	if _, err := repository.Get(orphan.CID); err != nil {
		t.Fatal("dry run deleted content")
	}
	removed, err = Collect(directory, repository, false)
	if err != nil || len(removed) != 1 {
		t.Fatalf("%v %v", removed, err)
	}
	if _, err := unixfs.ReadFile(root, repository.Get); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Get(orphan.CID); err == nil {
		t.Fatal("orphan retained")
	}
}
