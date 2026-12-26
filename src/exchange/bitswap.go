// Package exchange carries Bitswap 1.2 protobuf messages over authenticated Relaytor streams.
package exchange

import (
	"errors"
	stortor "github.com/ipelmar/stortor/src"
	message "github.com/ipfs/boxo/bitswap/message"
	protobuf "github.com/ipfs/boxo/bitswap/message/pb"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
)

type BlockReader interface {
	Get(cid.Cid) (stortor.Block, error)
}

func RequestBlock(stream io.ReadWriter, identifier cid.Cid) (stortor.Block, error) {
	request := message.New(false)
	request.AddEntry(identifier, 1, protobuf.Message_Wantlist_Block, true)
	if err := request.ToNetV1(stream); err != nil {
		return stortor.Block{}, err
	}
	response, _, err := message.FromNet(stream)
	if err != nil {
		return stortor.Block{}, err
	}
	for _, received := range response.Blocks() {
		if received.Cid().Equals(identifier) {
			block := stortor.Block{CID: identifier, Data: received.RawData()}
			return block, block.Verify()
		}
	}
	return stortor.Block{}, errors.New("provider did not return requested Bitswap block")
}

func ServeRequest(reader io.Reader, writer io.Writer, repository BlockReader) error {
	request, _, err := message.FromNet(reader)
	if err != nil {
		return err
	}
	if len(request.Wantlist()) > 128 {
		return errors.New("Bitswap wantlist too large")
	}
	response := message.New(false)
	for _, entry := range request.Wantlist() {
		if entry.Cancel {
			continue
		}
		block, err := repository.Get(entry.Cid)
		if err != nil {
			if entry.SendDontHave {
				response.AddDontHave(entry.Cid)
			}
			continue
		}
		if entry.WantType == protobuf.Message_Wantlist_Have {
			response.AddHave(entry.Cid)
			continue
		}
		if len(block.Data) > 2<<20 {
			return errors.New("block exceeds Bitswap block size limit")
		}
		encoded, err := blocks.NewBlockWithCid(block.Data, block.CID)
		if err != nil {
			return err
		}
		response.AddBlock(encoded)
		if response.Size() > 2<<20 {
			return errors.New("Bitswap response exceeds message size limit")
		}
	}
	return response.ToNetV1(writer)
}
