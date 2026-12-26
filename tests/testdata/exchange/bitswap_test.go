package exchange

import (
	stortor "github.com/ipelmar/stortor/src"
	"net"
	"testing"
)

func TestBitswapMessageExchange(t *testing.T) {
	repository := stortor.NewMemoryStore()
	block := stortor.NewBlock([]byte("Bitswap over Relaytor"))
	if err := repository.Put(block); err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	completed := make(chan error, 1)
	go func() { defer server.Close(); completed <- ServeRequest(server, server, repository) }()
	received, err := RequestBlock(client, block.CID)
	if err != nil {
		t.Fatal(err)
	}
	if string(received.Data) != string(block.Data) {
		t.Fatal("incorrect received content")
	}
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}
