package network

import (
	"context"
	"errors"
	"fmt"
	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"sync"
	"testing"
	"time"
)

type gatedCalls struct {
	fakeRelaytorClient
	entered chan struct{}
	release chan struct{}
}

func (c *gatedCalls) Call(ctx context.Context, _ relaytor.ContactID, _ relaytor.SessionOptions) (*relaytor.Session, error) {
	c.entered <- struct{}{}
	select {
	case <-c.release:
	case <-ctx.Done():
	}
	return nil, errors.New("test connection finished")
}
func TestNetworkFetchConcurrencyIsBounded(t *testing.T) {
	client := &gatedCalls{entered: make(chan struct{}, 8), release: make(chan struct{})}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			_, _ = manager.fetchBlock(ctx, &transferJob{}, stortor.NewBlock([]byte(fmt.Sprint(i))).CID, relaytor.Provider{BettorPeerID: fmt.Sprint(i)})
		}(i)
	}
	for i := 0; i < 4; i++ {
		select {
		case <-client.entered:
		case <-ctx.Done():
			t.Fatal("fetches did not run concurrently")
		}
	}
	select {
	case <-client.entered:
		t.Fatal("more than four network requests")
	case <-time.After(30 * time.Millisecond):
	}
	close(client.release)
	workers.Wait()
}
