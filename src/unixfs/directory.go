package unixfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

// BlockRepository is the storage contract required for directory import.
type BlockRepository interface {
	Put(stortor.Block) error
	Get(cid.Cid) (stortor.Block, error)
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
		file, err := os.Open(sourcePath)
		if err != nil {
			return cid.Undef, 0, err
		}
		identifier, err := ImportReader(file, repository.Put)
		closeError := file.Close()
		if err != nil {
			return cid.Undef, 0, err
		}
		if closeError != nil {
			return cid.Undef, 0, closeError
		}
		dagSize, err := DAGSize(identifier, repository.Get)
		if err != nil {
			return cid.Undef, 0, err
		}
		return identifier, dagSize, nil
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
	block := stortor.NewBlockWithCodec(cid.DagProtobuf, encodePBNode([]byte{8, 1}, links))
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
			completed := false
			defer func() {
				if !completed {
					_ = os.RemoveAll(destinationPath)
				}
			}()
			for _, link := range node.Links {
				if link.Name == "" || link.Name == "." || link.Name == ".." || strings.ContainsAny(link.Name, "/\\\x00") {
					return errors.New("unsafe directory entry name")
				}
				if err := ExportFilesystemPath(link.CID, filepath.Join(destinationPath, link.Name), repository); err != nil {
					return err
				}
			}
			completed = true
			return nil
		}
	}
	destination, err := os.OpenFile(destinationPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	writeError := WriteFile(identifier, repository.Get, destination)
	closeError := destination.Close()
	if writeError != nil {
		_ = os.Remove(destinationPath)
		return writeError
	}
	if closeError != nil {
		_ = os.Remove(destinationPath)
	}
	return closeError
}
