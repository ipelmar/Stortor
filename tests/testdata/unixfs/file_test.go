package unixfs

import (
	"bytes"
	"testing"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/go-cid"
)

func TestImportAndReadChunkedUnixFSFile(t *testing.T) {
	input := make([]byte, DefaultChunkSize*2+731)
	for index := range input {
		input[index] = byte(index*31 + 7)
	}
	root, blocks, err := ImportFile(input)
	if err != nil {
		t.Fatal(err)
	}
	if root.Version() != 1 || root.Type() != cid.DagProtobuf {
		t.Fatalf("root CID is %s, want CIDv1 dag-pb", root)
	}
	stored := make(map[string]bettoripfs.Block, len(blocks))
	for _, block := range blocks {
		if err := block.Verify(); err != nil {
			t.Fatalf("invalid imported block %s: %v", block.CID, err)
		}
		stored[block.CID.String()] = block
	}
	if len(blocks) != 4 {
		t.Fatalf("imported %d blocks, want root plus three raw leaves", len(blocks))
	}
	output, err := ReadFile(root, func(identifier cid.Cid) (bettoripfs.Block, error) {
		block, ok := stored[identifier.String()]
		if !ok {
			return bettoripfs.Block{}, errBlockMissing
		}
		return block, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output, input) {
		t.Fatal("UnixFS file reconstruction changed the content")
	}
}

func TestImportEmptyUnixFSFile(t *testing.T) {
	root, blocks, err := ImportFile(nil)
	if err != nil {
		t.Fatal(err)
	}
	output, err := ReadFile(root, func(identifier cid.Cid) (bettoripfs.Block, error) {
		for _, block := range blocks {
			if block.CID.Equals(identifier) {
				return block, nil
			}
		}
		return bettoripfs.Block{}, errBlockMissing
	})
	if err != nil || len(output) != 0 {
		t.Fatalf("read empty file: %q, %v", output, err)
	}
}

var errBlockMissing = &missingBlockError{}

type missingBlockError struct{}

func (*missingBlockError) Error() string { return "block missing from test store" }
