// Package bettoripfs implements content-addressed blocks for the Bettor-IPFS node.
package bettoripfs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

// CID is the lowercase hexadecimal SHA-256 digest used by this initial block format.
type CID string

// Block contains immutable bytes addressed by their content digest.
type Block struct {
	CID  CID
	Data []byte
}

// NewBlock copies data and computes its content identifier.
func NewBlock(data []byte) Block {
	copyOfData := append([]byte(nil), data...)
	digest := sha256.Sum256(copyOfData)
	return Block{CID: CID(hex.EncodeToString(digest[:])), Data: copyOfData}
}

// Verify rejects blocks whose bytes do not match their declared identifier.
func (block Block) Verify() error {
	if block.CID == "" || NewBlock(block.Data).CID != block.CID {
		return errors.New("block content does not match CID")
	}
	return nil
}
