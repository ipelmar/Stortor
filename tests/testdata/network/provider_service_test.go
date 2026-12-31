package network

import (
	"context"
	"testing"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
)

type stalledProviderClient struct {
	fakeRelaytorClient
	accepts      chan relaytor.Invite
	announcement chan struct{}
	calls        int
}

func (client *stalledProviderClient) Incoming(context.Context) (relaytor.IncomingCall, bool, error) {
	client.calls++
	switch client.calls {
	case 1, 2:
		return relaytor.IncomingCall{Invite: "first"}, true, nil
	default:
		return relaytor.IncomingCall{Invite: "second"}, true, nil
	}
}
func (client *stalledProviderClient) Accept(ctx context.Context, invite relaytor.Invite, _ relaytor.SessionOptions) (*relaytor.Session, error) {
	client.accepts <- invite
	<-ctx.Done()
	return nil, ctx.Err()
}
func (client *stalledProviderClient) FindProviders(ctx context.Context, _ string) ([]relaytor.Provider, error) {
	select {
	case client.announcement <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestProviderInboxContinuesDuringStalledSetupAndAnnouncements(t *testing.T) {
	client := &stalledProviderClient{accepts: make(chan relaytor.Invite, 8), announcement: make(chan struct{}, 1)}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(stortor.NewBlock([]byte("announce"))); err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- node.Serve(ctx) }()
	select {
	case <-client.announcement:
	case <-ctx.Done():
		t.Fatal("announcement did not start")
	}
	for _, expected := range []relaytor.Invite{"first", "second"} {
		select {
		case actual := <-client.accepts:
			if actual != expected {
				t.Fatalf("accepted %q, want %q", actual, expected)
			}
		case <-ctx.Done():
			t.Fatalf("setup stalled waiting for %q", expected)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("provider workers did not stop")
	}
}
