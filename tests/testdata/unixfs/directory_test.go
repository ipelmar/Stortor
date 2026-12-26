package unixfs

import (
	stortor "github.com/ipelmar/stortor/src"
	"os"
	"path/filepath"
	"testing"
)

func TestDirectoryImportExportPreservesNestedFiles(t *testing.T) {
	source := t.TempDir()
	if err := os.Mkdir(filepath.Join(source, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "nested", "hello.txt"), []byte("directory contents"), 0600); err != nil {
		t.Fatal(err)
	}
	repository, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	identifier, err := ImportFilesystemPath(source, repository)
	if err != nil {
		t.Fatal(err)
	}
	directoryBlock, err := repository.Get(identifier)
	if err != nil {
		t.Fatal(err)
	}
	directoryNode, err := DecodeFileNode(directoryBlock.Data)
	if err != nil {
		t.Fatal(err)
	}
	childInfo, err := os.Stat(filepath.Join(source, "nested", "hello.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(directoryNode.Links) != 1 {
		t.Fatalf("directory links: %d", len(directoryNode.Links))
	}
	linkedSize, err := DAGSize(directoryNode.Links[0].CID, repository.Get)
	if err != nil {
		t.Fatal(err)
	}
	if directoryNode.Links[0].BlockSize != linkedSize || linkedSize < uint64(childInfo.Size()) {
		t.Fatalf("DAG-PB link size=%d, actual encoded DAG size=%d, file size=%d", directoryNode.Links[0].BlockSize, linkedSize, childInfo.Size())
	}
	destination := filepath.Join(t.TempDir(), "exported")
	if err := ExportFilesystemPath(identifier, destination, repository); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(filepath.Join(destination, "nested", "hello.txt"))
	if err != nil || string(contents) != "directory contents" {
		t.Fatalf("contents=%q err=%v", contents, err)
	}
	if err := ExportFilesystemPath(identifier, destination, repository); err == nil {
		t.Fatal("overwrote existing destination")
	}
}

func TestDirectoryExportRejectsTraversal(t *testing.T) {
	repository, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leaf := stortor.NewBlock([]byte("contents"))
	if err := repository.Put(leaf); err != nil {
		t.Fatal(err)
	}
	directory := stortor.NewBlockWithCodec(0x70, encodePBNode([]byte{8, 1}, []Link{{CID: leaf.CID, Name: "../outside"}}))
	if err := repository.Put(directory); err != nil {
		t.Fatal(err)
	}
	if err := ExportFilesystemPath(directory.CID, filepath.Join(t.TempDir(), "output"), repository); err == nil {
		t.Fatal("accepted path traversal")
	}
}
