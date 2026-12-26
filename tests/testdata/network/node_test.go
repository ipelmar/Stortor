package network

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
)

type fakeRelaytorClient struct {
	providers  []relaytor.Provider
	advertised []relaytor.Provider
	lookupErr  error
}

func (client *fakeRelaytorClient) Status(context.Context) (relaytor.Status, error) {
	return relaytor.Status{ContactID: "fCgbkSRv5kmt35945Orajlux_nn-Ye5N2nD-bqkY5a0", BettorID: "local-bettor-id", Ready: true}, nil
}
func (client *fakeRelaytorClient) FindProviders(context.Context, string) ([]relaytor.Provider, error) {
	return append([]relaytor.Provider(nil), client.providers...), client.lookupErr
}
func (client *fakeRelaytorClient) AdvertiseProviders(_ context.Context, _ string, providers []relaytor.Provider) error {
	client.advertised = append([]relaytor.Provider(nil), providers...)
	return nil
}
func (*fakeRelaytorClient) Call(context.Context, relaytor.ContactID, relaytor.SessionOptions) (*relaytor.Session, error) {
	return nil, errors.New("not used in this test")
}
func (*fakeRelaytorClient) Incoming(context.Context) (relaytor.IncomingCall, bool, error) {
	return relaytor.IncomingCall{}, false, nil
}
func (*fakeRelaytorClient) Accept(context.Context, relaytor.Invite, relaytor.SessionOptions) (*relaytor.Session, error) {
	return nil, errors.New("not used in this test")
}

func TestAnnounceUsesRelaytorAndPreservesExistingProvider(t *testing.T) {
	existing := relaytor.Provider{BettorPeerID: "existing-peer", RelaytorContactID: "existing-contact"}
	client := &fakeRelaytorClient{providers: []relaytor.Provider{existing}}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	identifier := stortor.NewBlock([]byte("announce me")).CID
	if err := node.Announce(context.Background(), identifier); err != nil {
		t.Fatal(err)
	}
	if len(client.advertised) != 2 || client.advertised[0] != existing || client.advertised[1].BettorPeerID != node.PeerID() {
		t.Fatalf("announced provider list: %+v", client.advertised)
	}
}

func TestAnnounceDoesNotOverwriteOnLookupFailure(t *testing.T) {
	client := &fakeRelaytorClient{lookupErr: errors.New("circuit temporarily unavailable")}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Announce(context.Background(), stortor.NewBlock([]byte("failure")).CID); err == nil {
		t.Fatal("expected lookup failure")
	}
	if client.advertised != nil {
		t.Fatalf("published after failed lookup: %+v", client.advertised)
	}
}

func TestAnnounceReplicationCapacityOnlyForOptedInNodes(t *testing.T) {
	client := &fakeRelaytorClient{}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.AnnounceReplicationCapacity(context.Background()); err != nil {
		t.Fatal(err)
	}
	if client.advertised != nil {
		t.Fatal("replication-disabled node published capacity")
	}
	if err := node.EnableReplication(1024); err != nil {
		t.Fatal(err)
	}
	if err := node.AnnounceReplicationCapacity(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(client.advertised) != 1 || client.advertised[0].BettorPeerID != node.PeerID() {
		t.Fatalf("replication capacity providers: %+v", client.advertised)
	}
}

func TestReplicationRequestRequiresOptIn(t *testing.T) {
	var response bytes.Buffer
	node := &Node{}
	identifier := stortor.NewBlock([]byte("replication opt-in")).CID
	if err := node.serveReplicationRequest(context.Background(), &response, "contact-id", identifier.String()); err != nil {
		t.Fatal(err)
	}
	var receipt replicaReceipt
	if err := json.Unmarshal(response.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.OK || receipt.Error == "" {
		t.Fatalf("unexpected opt-in response: %+v", receipt)
	}
}

func TestReplicationLimitMustBePositive(t *testing.T) {
	if err := (&Node{}).EnableReplication(0); err == nil {
		t.Fatal("expected invalid replication limit error")
	}
}

func TestReplicaStatusRequiresCompletePinnedDAG(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("replica status"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}
	if err := store.Pin(block.CID); err != nil {
		t.Fatal(err)
	}
	node := &Node{store: store, peerID: "replica-peer"}
	var response bytes.Buffer
	if err := node.serveReplicaStatusRequest(&response, block.CID.String()); err != nil {
		t.Fatal(err)
	}
	var status replicaStatusReply
	if err := json.Unmarshal(response.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if status.CID != block.CID.String() || status.BettorPeerID != node.PeerID() || !status.Pinned || status.Error != "" {
		t.Fatalf("unexpected replica status: %+v", status)
	}
}

func TestTransferManagerReportsProviderLookupFailure(t *testing.T) {
	client := &fakeRelaytorClient{lookupErr: relaytor.ErrNoProvidersFound}
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(client, store)
	if err != nil {
		t.Fatal(err)
	}
	manager := NewTransferManager(node, store)
	identifier := stortor.NewBlock([]byte("missing provider")).CID
	if _, err := manager.Start(context.Background(), identifier, ""); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if progress, ok := manager.Get(identifier.String()); ok && progress.State == TransferFailed {
			if progress.Error == "" {
				t.Fatal("failed transfer has no error")
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("transfer did not report its provider lookup failure")
}

func TestRelaytorBlockStreamServesVerifiedCIDAndBytes(t *testing.T) {
	store, err := stortor.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	block := stortor.NewBlock([]byte("block bytes travel on the Relaytor stream"))
	if err := store.Put(block); err != nil {
		t.Fatal(err)
	}

	provider := &Node{store: store, peerID: "provider-bettor-id"}
	server, client := net.Pipe()
	defer client.Close()
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- provider.serveBlockStream(context.Background(), server, "")
		_ = server.Close()
	}()

	if _, err := io.WriteString(client, `{"action":"get","cid":"`+block.CID.String()+`"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(client)
	var header struct {
		OK       bool   `json:"ok"`
		CID      string `json:"cid"`
		Size     uint64 `json:"size"`
		Provider string `json:"provider"`
	}
	if err := json.NewDecoder(reader).Decode(&header); err != nil {
		t.Fatal(err)
	}
	if !header.OK || header.CID != block.CID.String() || header.Size != uint64(len(block.Data)) || header.Provider != provider.peerID {
		t.Fatalf("unexpected block response header: %+v", header)
	}
	data := make([]byte, header.Size)
	if _, err := io.ReadFull(reader, data); err != nil {
		t.Fatal(err)
	}
	if string(data) != string(block.Data) {
		t.Fatalf("received %q, want %q", data, block.Data)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}
