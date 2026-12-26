package unixfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/go-cid"
)

// BlockRepository is the storage contract required for directory import.
type BlockRepository interface {
	Put(bettoripfs.Block) error
	Get(cid.Cid) (bettoripfs.Block, error)
}

// ImportFilesystemPath imports a regular file or directory without following symlinks.
func ImportFilesystemPath(sourcePath string, repository BlockRepository) (cid.Cid, error) {
	identifier, _, err := importFilesystemEntry(sourcePath, repository)
	return identifier, err
}

func importFilesystemEntry(sourcePath string, repository BlockRepository) (cid.Cid, uint64, error) {
	information, err := os.Lstat(sourcePath)
	if err != nil {
		return cid.Undef, 0, err
	}
	if information.Mode().IsRegular() {
		contents, err := os.ReadFile(sourcePath)
		if err != nil {
			return cid.Undef, 0, err
		}
		identifier, blocks, err := ImportFile(contents)
		if err != nil {
			return cid.Undef, 0, err
		}
		var encodedSize uint64
		for _, block := range blocks {
			if err := repository.Put(block); err != nil {
				return cid.Undef, 0, err
			}
			encodedSize += uint64(len(block.Data))
		}
		return identifier, encodedSize, nil
	}
	if !information.IsDir() {
		return cid.Undef, 0, errors.New("only regular files and directories can be imported")
	}
	entries, err := os.ReadDir(sourcePath)
	if err != nil {
		return cid.Undef, 0, err
	}
	links := make([]Link, 0, len(entries))
	var encodedSize uint64
	for _, entry := range entries {
		identifier, childSize, err := importFilesystemEntry(filepath.Join(sourcePath, entry.Name()), repository)
		if err != nil {
			return cid.Undef, 0, err
		}
		links = append(links, Link{CID: identifier, Name: entry.Name(), BlockSize: childSize})
		encodedSize += childSize
	}
	// UnixFS Data message with Type=Directory.
	block := bettoripfs.NewBlockWithCodec(cid.DagProtobuf, encodePBNode([]byte{8, 1}, links))
	if err := repository.Put(block); err != nil {
		return cid.Undef, 0, err
	}
	return block.CID, encodedSize + uint64(len(block.Data)), nil
}

// ExportFilesystemPath creates a new destination and refuses to overwrite existing paths.
func ExportFilesystemPath(identifier cid.Cid, destinationPath string, repository BlockRepository) error {
	block, err := repository.Get(identifier)
	if err != nil {
		return err
	}
	if identifier.Type() == cid.DagProtobuf {
		node, err := DecodeFileNode(block.Data)
		if err != nil {
			return err
		}
		if node.IsDirectory {
			if err := os.Mkdir(destinationPath, 0700); err != nil {
				return err
			}
			for _, link := range node.Links {
				if link.Name == "" || link.Name == "." || link.Name == ".." || strings.ContainsAny(link.Name, "/\\\x00") {
					return errors.New("unsafe directory entry name")
				}
				if err := ExportFilesystemPath(link.CID, filepath.Join(destinationPath, link.Name), repository); err != nil {
					return err
				}
			}
			return nil
		}
	}
	contents, err := ReadFile(identifier, repository.Get)
	if err != nil {
		return err
	}
	destination, err := os.OpenFile(destinationPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeError := destination.Write(contents)
	closeError := destination.Close()
	if writeError != nil {
		return writeError
	}
	return closeError
}
