package unixfs

import (
	"bytes"
	"io"
	"testing"

	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

type boundedReadTracker struct {
	reader  io.Reader
	largest int
}

func (tracker *boundedReadTracker) Read(destination []byte) (int, error) {
	if len(destination) > tracker.largest {
		tracker.largest = len(destination)
	}
	return tracker.reader.Read(destination)
}

func TestImportReaderProcessesLargeContentInBoundedReads(t *testing.T) {
	input := bytes.Repeat([]byte("streamed chunk"), DefaultChunkSize*3/14+1)
	tracker := &boundedReadTracker{reader: bytes.NewReader(input)}
	store := stortor.NewMemoryStore()
	identifier, err := ImportReader(tracker, store.Put)
	if err != nil {
		t.Fatal(err)
	}
	if tracker.largest > DefaultChunkSize+1 {
		t.Fatalf("reader requested %d bytes at once", tracker.largest)
	}
	var output bytes.Buffer
	if err := WriteFile(identifier, store.Get, &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), input) {
		t.Fatal("stream import changed file bytes")
	}
}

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
	stored := make(map[string]stortor.Block, len(blocks))
	for _, block := range blocks {
		if err := block.Verify(); err != nil {
			t.Fatalf("invalid imported block %s: %v", block.CID, err)
		}
		stored[block.CID.String()] = block
	}
	if len(blocks) != 4 {
		t.Fatalf("imported %d blocks, want root plus three raw leaves", len(blocks))
	}
	output, err := ReadFile(root, func(identifier cid.Cid) (stortor.Block, error) {
		block, ok := stored[identifier.String()]
		if !ok {
			return stortor.Block{}, errBlockMissing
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

func TestDAGSizeCountsRepeatedChunkLinks(t *testing.T) {
	chunk := make([]byte, DefaultChunkSize)
	for index := range chunk {
		chunk[index] = byte(index % 239)
	}
	input := append(bytes.Clone(chunk), chunk...)
	root, blocks, err := ImportFile(input)
	if err != nil {
		t.Fatal(err)
	}
	stored := make(map[string]stortor.Block, len(blocks))
	for _, block := range blocks {
		stored[block.CID.String()] = block
	}
	actualSize, err := DAGSize(root, func(identifier cid.Cid) (stortor.Block, error) {
		block, found := stored[identifier.String()]
		if !found {
			return stortor.Block{}, errBlockMissing
		}
		return block, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rootBlock := stored[root.String()]
	rootNode, err := DecodeFileNode(rootBlock.Data)
	if err != nil {
		t.Fatal(err)
	}
	var expectedSize uint64 = uint64(len(rootBlock.Data))
	for _, link := range rootNode.Links {
		if link.BlockSize == 0 {
			t.Fatal("imported link has no cumulative block size")
		}
		expectedSize += link.BlockSize
	}
	if actualSize != expectedSize {
		t.Fatalf("DAG size=%d, want %d", actualSize, expectedSize)
	}
}

func TestImportEmptyUnixFSFile(t *testing.T) {
	root, blocks, err := ImportFile(nil)
	if err != nil {
		t.Fatal(err)
	}
	output, err := ReadFile(root, func(identifier cid.Cid) (stortor.Block, error) {
		for _, block := range blocks {
			if block.CID.Equals(identifier) {
				return block, nil
			}
		}
		return stortor.Block{}, errBlockMissing
	})
	if err != nil || len(output) != 0 {
		t.Fatalf("read empty file: %q, %v", output, err)
	}
}

var errBlockMissing = &missingBlockError{}

type missingBlockError struct{}

func (*missingBlockError) Error() string { return "block missing from test store" }
