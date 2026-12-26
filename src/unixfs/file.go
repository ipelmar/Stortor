// Package unixfs implements the standard UnixFS file node layout used by
// Bettor-IPFS for CIDv1 DAG-PB files and raw data leaves.
package unixfs

import (
	"errors"
	"fmt"

	"github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipfs/go-cid"
	"google.golang.org/protobuf/encoding/protowire"
)

const DefaultChunkSize = 256 << 10
const maximumLinksPerNode = 174

type Link struct {
	CID       cid.Cid
	Name      string
	BlockSize uint64
}

type FileNode struct {
	IsDirectory bool
	InlineData  []byte
	FileSize    uint64
	BlockSizes  []uint64
	Links       []Link
	HasInline   bool
}

type subtree struct {
	cid      cid.Cid
	fileSize uint64
	dagSize  uint64
	encoded  []byte
	blocks   []bettoripfs.Block
}

// ImportFile creates a balanced UnixFS file DAG with raw leaves and CIDv1
// DAG-PB internal nodes. Every generated block is returned for local storage.
func ImportFile(data []byte) (cid.Cid, []bettoripfs.Block, error) {
	if len(data) <= DefaultChunkSize {
		encoded := encodeUnixFSFile(data, nil)
		rootBytes := encodePBNode(encoded, nil)
		root := bettoripfs.NewBlockWithCodec(cid.DagProtobuf, rootBytes)
		return root.CID, []bettoripfs.Block{root}, nil
	}

	children := make([]subtree, 0, (len(data)+DefaultChunkSize-1)/DefaultChunkSize)
	allBlocks := make([]bettoripfs.Block, 0, len(children)+4)
	for offset := 0; offset < len(data); offset += DefaultChunkSize {
		end := offset + DefaultChunkSize
		if end > len(data) {
			end = len(data)
		}
		leaf := bettoripfs.NewBlock(data[offset:end])
		children = append(children, subtree{cid: leaf.CID, fileSize: uint64(len(leaf.Data)), dagSize: uint64(len(leaf.Data))})
		allBlocks = append(allBlocks, leaf)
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
				return cid.Undef, nil, err
			}
			parents = append(parents, parent)
			allBlocks = append(allBlocks, parent.blocks...)
		}
		children = parents
	}
	root, err := buildParent(children)
	if err != nil {
		return cid.Undef, nil, err
	}
	allBlocks = append(allBlocks, root.blocks...)
	return root.cid, allBlocks, nil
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
	block := bettoripfs.NewBlockWithCodec(cid.DagProtobuf, encoded)
	dagSize += uint64(len(encoded))
	return subtree{cid: block.CID, fileSize: fileSize, dagSize: dagSize, encoded: encoded, blocks: []bettoripfs.Block{block}}, nil
}

func encodeUnixFSFile(inline []byte, blockSizes []uint64) []byte {
	encoded := protowire.AppendTag(nil, 1, protowire.VarintType)
	encoded = protowire.AppendVarint(encoded, 2) // UnixFS DataType File.
	if inline != nil {
		encoded = protowire.AppendTag(encoded, 2, protowire.BytesType)
		encoded = protowire.AppendBytes(encoded, inline)
	}
	var fileSize uint64
	for _, blockSize := range blockSizes {
		fileSize += blockSize
	}
	if inline != nil {
		fileSize = uint64(len(inline))
	}
	encoded = protowire.AppendTag(encoded, 3, protowire.VarintType)
	encoded = protowire.AppendVarint(encoded, fileSize)
	for _, blockSize := range blockSizes {
		encoded = protowire.AppendTag(encoded, 4, protowire.VarintType)
		encoded = protowire.AppendVarint(encoded, blockSize)
	}
	return encoded
}

func encodePBNode(data []byte, links []Link) []byte {
	encoded := protowire.AppendTag(nil, 1, protowire.BytesType)
	encoded = protowire.AppendBytes(encoded, data)
	for _, link := range links {
		linkData := protowire.AppendTag(nil, 1, protowire.BytesType)
		linkData = protowire.AppendBytes(linkData, link.CID.Bytes())
		if link.Name != "" {
			linkData = protowire.AppendTag(linkData, 2, protowire.BytesType)
			linkData = protowire.AppendString(linkData, link.Name)
		}
		linkData = protowire.AppendTag(linkData, 3, protowire.VarintType)
		linkData = protowire.AppendVarint(linkData, link.BlockSize)
		encoded = protowire.AppendTag(encoded, 2, protowire.BytesType)
		encoded = protowire.AppendBytes(encoded, linkData)
	}
	return encoded
}

// DecodeFileNode decodes a dag-pb block and requires UnixFS File data.
func DecodeFileNode(encoded []byte) (FileNode, error) {
	var unixFSData []byte
	links := make([]Link, 0)
	remaining := encoded
	for len(remaining) != 0 {
		field, wireType, tagLength := protowire.ConsumeTag(remaining)
		if tagLength < 0 {
			return FileNode{}, protowire.ParseError(tagLength)
		}
		remaining = remaining[tagLength:]
		switch {
		case field == 1 && wireType == protowire.BytesType:
			value, length := protowire.ConsumeBytes(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			unixFSData = append([]byte(nil), value...)
			remaining = remaining[length:]
		case field == 2 && wireType == protowire.BytesType:
			value, length := protowire.ConsumeBytes(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			link, err := decodePBLink(value)
			if err != nil {
				return FileNode{}, err
			}
			links = append(links, link)
			remaining = remaining[length:]
		default:
			length := protowire.ConsumeFieldValue(field, wireType, remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			remaining = remaining[length:]
		}
	}
	file, err := decodeUnixFSData(unixFSData)
	if err != nil {
		return FileNode{}, err
	}
	file.Links = links
	if !file.IsDirectory && len(file.BlockSizes) != len(links) {
		return FileNode{}, errors.New("UnixFS block size count does not match DAG links")
	}
	return file, nil
}

func decodePBLink(encoded []byte) (Link, error) {
	var result Link
	var hasHash bool
	remaining := encoded
	for len(remaining) != 0 {
		field, wireType, tagLength := protowire.ConsumeTag(remaining)
		if tagLength < 0 {
			return Link{}, protowire.ParseError(tagLength)
		}
		remaining = remaining[tagLength:]
		switch {
		case field == 1 && wireType == protowire.BytesType:
			value, length := protowire.ConsumeBytes(remaining)
			if length < 0 {
				return Link{}, protowire.ParseError(length)
			}
			identifier, err := cid.Cast(value)
			if err != nil {
				return Link{}, err
			}
			result.CID, hasHash = identifier, true
			remaining = remaining[length:]
		case field == 2 && wireType == protowire.BytesType:
			value, length := protowire.ConsumeString(remaining)
			if length < 0 {
				return Link{}, protowire.ParseError(length)
			}
			result.Name = value
			remaining = remaining[length:]
		case field == 3 && wireType == protowire.VarintType:
			value, length := protowire.ConsumeVarint(remaining)
			if length < 0 {
				return Link{}, protowire.ParseError(length)
			}
			result.BlockSize = value
			remaining = remaining[length:]
		default:
			length := protowire.ConsumeFieldValue(field, wireType, remaining)
			if length < 0 {
				return Link{}, protowire.ParseError(length)
			}
			remaining = remaining[length:]
		}
	}
	if !hasHash {
		return Link{}, errors.New("DAG-PB link has no CID")
	}
	return result, nil
}

func decodeUnixFSData(encoded []byte) (FileNode, error) {
	var result FileNode
	var fileType uint64
	remaining := encoded
	for len(remaining) != 0 {
		field, wireType, tagLength := protowire.ConsumeTag(remaining)
		if tagLength < 0 {
			return FileNode{}, protowire.ParseError(tagLength)
		}
		remaining = remaining[tagLength:]
		switch {
		case field == 1 && wireType == protowire.VarintType:
			value, length := protowire.ConsumeVarint(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			fileType = value
			remaining = remaining[length:]
		case field == 2 && wireType == protowire.BytesType:
			value, length := protowire.ConsumeBytes(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			result.InlineData = append([]byte(nil), value...)
			result.HasInline = true
			remaining = remaining[length:]
		case field == 3 && wireType == protowire.VarintType:
			value, length := protowire.ConsumeVarint(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			result.FileSize = value
			remaining = remaining[length:]
		case field == 4 && wireType == protowire.VarintType:
			value, length := protowire.ConsumeVarint(remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			result.BlockSizes = append(result.BlockSizes, value)
			remaining = remaining[length:]
		default:
			length := protowire.ConsumeFieldValue(field, wireType, remaining)
			if length < 0 {
				return FileNode{}, protowire.ParseError(length)
			}
			remaining = remaining[length:]
		}
	}
	result.IsDirectory = fileType == 1
	if fileType != 2 && fileType != 1 {
		return FileNode{}, fmt.Errorf("UnixFS node type %d is not a file", fileType)
	}
	return result, nil
}

// ReadFile reconstructs a UnixFS file from a block getter. Raw CIDs are
// accepted as single-block files; directories and other codecs are rejected.
func ReadFile(root cid.Cid, get func(cid.Cid) (bettoripfs.Block, error)) ([]byte, error) {
	return readFile(root, get, make(map[string]bool))
}

func readFile(identifier cid.Cid, get func(cid.Cid) (bettoripfs.Block, error), visiting map[string]bool) ([]byte, error) {
	key := identifier.String()
	if visiting[key] {
		return nil, errors.New("cycle in UnixFS file DAG")
	}
	visiting[key] = true
	defer delete(visiting, key)
	block, err := get(identifier)
	if err != nil {
		return nil, err
	}
	if identifier.Type() == cid.Raw {
		return block.Data, nil
	}
	if identifier.Type() != cid.DagProtobuf {
		return nil, fmt.Errorf("unsupported file block codec 0x%x", identifier.Type())
	}
	node, err := DecodeFileNode(block.Data)
	if err != nil {
		return nil, err
	}
	if node.IsDirectory {
		return nil, errors.New("cannot read a directory as a file")
	}
	if node.HasInline {
		if uint64(len(node.InlineData)) != node.FileSize || len(node.Links) != 0 {
			return nil, errors.New("invalid inline UnixFS file node")
		}
		return node.InlineData, nil
	}
	result := make([]byte, 0, node.FileSize)
	for index, link := range node.Links {
		content, err := readFile(link.CID, get, visiting)
		if err != nil {
			return nil, err
		}
		if uint64(len(content)) != node.BlockSizes[index] {
			return nil, errors.New("UnixFS child size does not match parent")
		}
		result = append(result, content...)
	}
	if uint64(len(result)) != node.FileSize {
		return nil, errors.New("UnixFS total file size does not match content")
	}
	return result, nil
}

// ChildCIDs returns file block dependencies that are not already present in
// the supplied local getter.
func ChildCIDs(block bettoripfs.Block) ([]cid.Cid, error) {
	if block.CID.Type() == cid.Raw {
		return nil, nil
	}
	if block.CID.Type() != cid.DagProtobuf {
		return nil, fmt.Errorf("unsupported block codec 0x%x", block.CID.Type())
	}
	node, err := DecodeFileNode(block.Data)
	if err != nil {
		return nil, err
	}
	children := make([]cid.Cid, len(node.Links))
	for index, link := range node.Links {
		children[index] = link.CID
	}
	return children, nil
}
