package unixfs

import (
	"errors"
	"fmt"

	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
	"google.golang.org/protobuf/encoding/protowire"
)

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

// ChildCIDs returns file block dependencies that are not already present in
// the supplied local getter.
func ChildCIDs(block stortor.Block) ([]cid.Cid, error) {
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
