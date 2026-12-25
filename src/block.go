// Package bettoripfs implements content-addressed blocks for the Bettor-IPFS node.
package bettoripfs

import (
	"errors"

	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

// CID is a standard CIDv1 using raw codec and sha2-256.
type CID = cid.Cid

// Block contains immutable bytes addressed by their content digest.
type Block struct {
	CID  CID
	Data []byte
}

// NewBlock copies data and computes its content identifier.
func NewBlock(data []byte) Block {
	return NewBlockWithCodec(cid.Raw, data)
}

// NewBlockWithCodec creates a CIDv1 block with the requested multicodec.
func NewBlockWithCodec(codec uint64, data []byte) Block {
	copyOfData := append([]byte(nil), data...)
	digest, _ := multihash.Sum(copyOfData, multihash.SHA2_256, -1)
	return Block{CID: cid.NewCidV1(codec, digest), Data: copyOfData}
}

// Verify rejects blocks whose bytes do not match their declared identifier.
func (block Block) Verify() error {
	if !block.CID.Defined() {
		return errors.New("block CID is undefined")
	}
	calculated, err := block.CID.Prefix().Sum(block.Data)
	if err != nil || !calculated.Equals(block.CID) {
		return errors.New("block content does not match CID")
	}
	return nil
}
