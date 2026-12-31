// Package unixfs implements the standard UnixFS file node layout used by
// StorTor for CIDv1 DAG-PB files and raw data leaves.
package unixfs

import (
	"bufio"
	"bytes"
	"errors"
	"io"

	"github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

const DefaultChunkSize = 256 << 10
const maximumLinksPerNode = 174

type subtree struct {
	cid      cid.Cid
	fileSize uint64
	dagSize  uint64
	encoded  []byte
}

// ImportFile creates a balanced UnixFS file DAG with raw leaves and CIDv1
// DAG-PB internal nodes. Every generated block is returned for local storage.
func ImportFile(data []byte) (cid.Cid, []stortor.Block, error) {
	blocks := make([]stortor.Block, 0)
	identifier, err := ImportReader(bytes.NewReader(data), func(block stortor.Block) error { blocks = append(blocks, block); return nil })
	return identifier, blocks, err
}

// ImportReader writes chunks as they are read and retains only DAG metadata.
func ImportReader(source io.Reader, persist func(stortor.Block) error) (cid.Cid, error) {
	reader := bufio.NewReaderSize(source, DefaultChunkSize+1)
	first, readError := io.ReadAll(io.LimitReader(reader, DefaultChunkSize+1))
	if readError != nil {
		return cid.Undef, readError
	}
	if len(first) <= DefaultChunkSize {
		encoded := encodeUnixFSFile(first, nil)
		root := stortor.NewBlockWithCodec(cid.DagProtobuf, encodePBNode(encoded, nil))
		if err := persist(root); err != nil {
			return cid.Undef, err
		}
		return root.CID, nil
	}
	children := make([]subtree, 0, 4)
	chunk := first[:DefaultChunkSize]
	leaf := stortor.NewBlock(chunk)
	if err := persist(leaf); err != nil {
		return cid.Undef, err
	}
	children = append(children, subtree{cid: leaf.CID, fileSize: uint64(len(leaf.Data)), dagSize: uint64(len(leaf.Data))})
	remaining := io.MultiReader(bytes.NewReader(first[DefaultChunkSize:]), reader)
	chunkBytes := make([]byte, DefaultChunkSize)
	for {
		count, err := io.ReadFull(remaining, chunkBytes)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return cid.Undef, err
		}
		if count > 0 {
			leaf := stortor.NewBlock(chunkBytes[:count])
			if storeError := persist(leaf); storeError != nil {
				return cid.Undef, storeError
			}
			children = append(children, subtree{cid: leaf.CID, fileSize: uint64(count), dagSize: uint64(count)})
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
	}
	for len(children) > maximumLinksPerNode {
		parents := make([]subtree, 0, (len(children)+maximumLinksPerNode-1)/maximumLinksPerNode)
		for offset := 0; offset < len(children); offset += maximumLinksPerNode {
			end := offset + maximumLinksPerNode
			if end > len(children) {
				end = len(children)
			}
			parent, err := buildParent(children[offset:end])
			if err != nil {
				return cid.Undef, err
			}
			block := stortor.NewBlockWithCodec(cid.DagProtobuf, parent.encoded)
			if err := persist(block); err != nil {
				return cid.Undef, err
			}
			parents = append(parents, parent)
		}
		children = parents
	}
	root, err := buildParent(children)
	if err != nil {
		return cid.Undef, err
	}
	rootBlock := stortor.NewBlockWithCodec(cid.DagProtobuf, root.encoded)
	if err := persist(rootBlock); err != nil {
		return cid.Undef, err
	}
	return rootBlock.CID, nil
}

func buildParent(children []subtree) (subtree, error) {
	if len(children) == 0 || len(children) > maximumLinksPerNode {
		return subtree{}, errors.New("invalid UnixFS parent link count")
	}
	links := make([]Link, 0, len(children))
	blockSizes := make([]uint64, 0, len(children))
	var fileSize, dagSize uint64
	for _, child := range children {
		links = append(links, Link{CID: child.cid, BlockSize: child.dagSize})
		blockSizes = append(blockSizes, child.fileSize)
		fileSize += child.fileSize
		dagSize += child.dagSize
	}
	data := encodeUnixFSFile(nil, blockSizes)
	encoded := encodePBNode(data, links)
	block := stortor.NewBlockWithCodec(cid.DagProtobuf, encoded)
	dagSize += uint64(len(encoded))
	return subtree{cid: block.CID, fileSize: fileSize, dagSize: dagSize, encoded: encoded}, nil
}
