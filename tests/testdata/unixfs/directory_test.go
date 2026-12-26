package unixfs

import (
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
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
	repository, err := bettoripfs.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	identifier, err := ImportFilesystemPath(source, repository)
	if err != nil {
		t.Fatal(err)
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
	repository, err := bettoripfs.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leaf := bettoripfs.NewBlock([]byte("contents"))
	if err := repository.Put(leaf); err != nil {
		t.Fatal(err)
	}
	directory := bettoripfs.NewBlockWithCodec(0x70, encodePBNode([]byte{8, 1}, []Link{{CID: leaf.CID, Name: "../outside"}}))
	if err := repository.Put(directory); err != nil {
		t.Fatal(err)
	}
	if err := ExportFilesystemPath(directory.CID, filepath.Join(t.TempDir(), "output"), repository); err == nil {
		t.Fatal("accepted path traversal")
	}
}
