package unixfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

// ReadFile reconstructs a UnixFS file from a block getter. Raw CIDs are
// accepted as single-block files; directories and other codecs are rejected.
func ReadFile(root cid.Cid, get func(cid.Cid) (stortor.Block, error)) ([]byte, error) {
	var result bytes.Buffer
	if err := WriteFile(root, get, &result); err != nil {
		return nil, err
	}
	return result.Bytes(), nil
}

// WriteFile traverses a UnixFS DAG and writes each verified leaf immediately.
func WriteFile(root cid.Cid, get func(cid.Cid) (stortor.Block, error), destination io.Writer) error {
	return writeFile(root, get, destination, make(map[string]bool))
}

// DAGSize returns the encoded byte size of a UnixFS DAG, including descendants.
func DAGSize(root cid.Cid, get func(cid.Cid) (stortor.Block, error)) (uint64, error) {
	knownSizes := make(map[string]uint64)
	active := make(map[string]bool)
	var measure func(cid.Cid) (uint64, error)
	measure = func(identifier cid.Cid) (uint64, error) {
		key := identifier.String()
		if size, known := knownSizes[key]; known {
			return size, nil
		}
		if active[key] {
			return 0, errors.New("cycle in UnixFS block DAG")
		}
		active[key] = true
		defer delete(active, key)
		block, err := get(identifier)
		if err != nil {
			return 0, err
		}
		total := uint64(len(block.Data))
		children, err := ChildCIDs(block)
		if err != nil {
			return 0, err
		}
		for _, child := range children {
			childSize, err := measure(child)
			if err != nil {
				return 0, err
			}
			total += childSize
		}
		knownSizes[key] = total
		return total, nil
	}
	return measure(root)
}

func FileSize(identifier cid.Cid, get func(cid.Cid) (stortor.Block, error)) (uint64, error) {
	block, err := get(identifier)
	if err != nil {
		return 0, err
	}
	if identifier.Type() == cid.Raw {
		return uint64(len(block.Data)), nil
	}
	if identifier.Type() != cid.DagProtobuf {
		return 0, fmt.Errorf("unsupported file block codec 0x%x", identifier.Type())
	}
	node, err := DecodeFileNode(block.Data)
	if err != nil {
		return 0, err
	}
	if node.IsDirectory {
		return 0, errors.New("directory has no file byte size")
	}
	return node.FileSize, nil
}

func writeFile(identifier cid.Cid, get func(cid.Cid) (stortor.Block, error), destination io.Writer, visiting map[string]bool) error {
	key := identifier.String()
	if visiting[key] {
		return errors.New("cycle in UnixFS file DAG")
	}
	visiting[key] = true
	defer delete(visiting, key)
	block, err := get(identifier)
	if err != nil {
		return err
	}
	if identifier.Type() == cid.Raw {
		return writeContent(destination, block.Data)
	}
	if identifier.Type() != cid.DagProtobuf {
		return fmt.Errorf("unsupported file block codec 0x%x", identifier.Type())
	}
	node, err := DecodeFileNode(block.Data)
	if err != nil {
		return err
	}
	if node.IsDirectory {
		return errors.New("cannot read a directory as a file")
	}
	if node.HasInline {
		if uint64(len(node.InlineData)) != node.FileSize || len(node.Links) != 0 {
			return errors.New("invalid inline UnixFS file node")
		}
		return writeContent(destination, node.InlineData)
	}
	var total uint64
	for index, link := range node.Links {
		var countWriter countingWriter
		countWriter.destination = destination
		if err := writeFile(link.CID, get, &countWriter, visiting); err != nil {
			return err
		}
		if countWriter.count != node.BlockSizes[index] {
			return errors.New("UnixFS child size does not match parent")
		}
		total += countWriter.count
	}
	if total != node.FileSize {
		return errors.New("UnixFS total file size does not match content")
	}
	return nil
}

type countingWriter struct {
	destination io.Writer
	count       uint64
}

func (writer *countingWriter) Write(data []byte) (int, error) {
	count, err := writer.destination.Write(data)
	writer.count += uint64(count)
	return count, err
}

func writeContent(destination io.Writer, content []byte) error {
	written, err := destination.Write(content)
	if err == nil && written != len(content) {
		return io.ErrShortWrite
	}
	return err
}
