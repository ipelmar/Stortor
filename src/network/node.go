package network

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	ipfsnode "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/exchange"
	"github.com/ipelmar/stortor/src/naming"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

const maxBlockSize = 64 << 20
const maxFrameSize = 4096
const providerRefreshInterval = 5 * time.Minute
const incomingPollInterval = 1 * time.Second

type Node struct {
	client    RelaytorClient
	store     *ipfsnode.FileStore
	peerID    string
	contactID relaytor.ContactID
	OnError   func(error)
}

// RelaytorClient is the sole node-to-node transport used by StorTor.
// The production implementation is Relaytor's client over Bettor's local API.
type RelaytorClient interface {
	Status(context.Context) (relaytor.Status, error)
	FindProviders(context.Context, string) ([]relaytor.Provider, error)
	AdvertiseProviders(context.Context, string, []relaytor.Provider) error
	Call(context.Context, relaytor.ContactID, relaytor.SessionOptions) (*relaytor.Session, error)
	Incoming(context.Context) (relaytor.IncomingCall, bool, error)
	Accept(context.Context, relaytor.Invite, relaytor.SessionOptions) (*relaytor.Session, error)
}

func New(client RelaytorClient, store *ipfsnode.FileStore) (*Node, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	status, err := client.Status(ctx)
	if err != nil {
		return nil, err
	}
	if !status.Ready {
		return nil, errors.New("Bettor circuits are not ready")
	}
	contact, err := relaytor.ParseContactID(string(status.ContactID))
	if err != nil {
		return nil, err
	}
	return &Node{client: client, store: store, peerID: status.BettorID, contactID: contact}, nil
}
func (node *Node) PeerID() string { return node.peerID }
func (node *Node) Announce(ctx context.Context, identifier cid.Cid) error {
	providers, err := node.client.FindProviders(ctx, identifier.String())
	if err != nil {
		if !errors.Is(err, relaytor.ErrNoProvidersFound) {
			return fmt.Errorf("find providers for %s: %w", identifier, err)
		}
		providers = nil
	}
	for index, provider := range providers {
		if provider.BettorPeerID == node.peerID {
			providers[index].RelaytorContactID = node.contactID
			return node.client.AdvertiseProviders(ctx, identifier.String(), providers)
		}
	}
	providers = append(providers, relaytor.Provider{BettorPeerID: node.peerID, RelaytorContactID: node.contactID})
	return node.client.AdvertiseProviders(ctx, identifier.String(), providers)
}
func (node *Node) AnnounceAll(ctx context.Context) error {
	var firstError error
	if err := node.AnnouncePublishedNames(ctx); err != nil {
		firstError = err
	}
	identifiers, err := node.store.ListBlocks()
	if err != nil {
		if firstError != nil {
			return firstError
		}
		return err
	}
	for _, identifier := range identifiers {
		if err := node.Announce(ctx, identifier); err != nil && firstError == nil {
			firstError = err
		}
	}
	return firstError
}
func (node *Node) Fetch(ctx context.Context, identifier cid.Cid, peerID string) (ipfsnode.Block, error) {
	providers, err := node.client.FindProviders(ctx, identifier.String())
	if err != nil {
		return ipfsnode.Block{}, err
	}
	var selected *relaytor.Provider
	for index := range providers {
		if providers[index].BettorPeerID == peerID {
			selected = &providers[index]
			break
		}
	}
	if selected == nil {
		return ipfsnode.Block{}, fmt.Errorf("Bettor peer %s does not advertise this CID", peerID)
	}
	return node.fetchFromProvider(ctx, identifier, *selected)
}

func (node *Node) fetchFromProvider(ctx context.Context, identifier cid.Cid, provider relaytor.Provider) (ipfsnode.Block, error) {
	if client, ok := node.client.(checkpointClient); ok {
		block, err := node.resumableBlock(ctx, identifier, provider, client)
		if !errors.Is(err, errLegacyBlockProvider) {
			return block, err
		}
	}
	block, err := node.fetchBlockFromProvider(ctx, identifier, provider)
	if err != nil {
		return ipfsnode.Block{}, err
	}
	if err := node.store.Put(block); err != nil {
		return ipfsnode.Block{}, err
	}
	return block, nil
}

func (node *Node) fetchBlockFromProvider(ctx context.Context, identifier cid.Cid, provider relaytor.Provider) (ipfsnode.Block, error) {
	session, err := node.client.Call(ctx, provider.RelaytorContactID, relaytor.SessionOptions{})
	if err != nil {
		return ipfsnode.Block{}, err
	}
	defer session.Close()
	if session.PeerID != provider.RelaytorContactID {
		return ipfsnode.Block{}, errors.New("Relaytor authenticated a different provider")
	}
	if err := json.NewEncoder(session).Encode(map[string]string{"action": "bitswap/1.2"}); err != nil {
		return ipfsnode.Block{}, err
	}
	block, err := exchange.RequestBlock(session, identifier)
	if err != nil {
		return ipfsnode.Block{}, err
	}
	return block, nil
}

// FetchRecursive fetches a UnixFS file's full block DAG from one provider over
// Relaytor sessions. Every received block is verified before local storage.
func (node *Node) FetchRecursive(ctx context.Context, identifier cid.Cid, peerID string) error {
	providers, err := node.client.FindProviders(ctx, identifier.String())
	if err != nil {
		return err
	}
	var selected *relaytor.Provider
	for index := range providers {
		if providers[index].BettorPeerID == peerID {
			selected = &providers[index]
			break
		}
	}
	if selected == nil {
		return fmt.Errorf("Bettor peer %s does not advertise this CID", peerID)
	}
	visited := make(map[string]bool)
	var fetch func(cid.Cid) error
	fetch = func(current cid.Cid) error {
		if visited[current.String()] {
			return nil
		}
		visited[current.String()] = true
		block, err := node.fetchFromProvider(ctx, current, *selected)
		if err != nil {
			return err
		}
		children, err := unixfs.ChildCIDs(block)
		if err != nil {
			return err
		}
		for _, child := range children {
			if err := fetch(child); err != nil {
				return err
			}
		}
		return nil
	}
	return fetch(identifier)
}
func (node *Node) Serve(ctx context.Context) error {
	pollTicker := time.NewTicker(incomingPollInterval)
	refreshTicker := time.NewTicker(providerRefreshInterval)
	defer pollTicker.Stop()
	defer refreshTicker.Stop()
	acceptedInvites := make(map[string]time.Time)
	if client, ok := node.client.(checkpointClient); ok {
		node.resumeProviders(ctx, client)
	}
	for {
		poll, pollCancel := context.WithTimeout(ctx, 5*time.Second)
		call, found, err := node.client.Incoming(poll)
		pollCancel()
		if err == nil && found {
			inviteKey := string(call.Invite)
			if _, alreadyAccepted := acceptedInvites[inviteKey]; alreadyAccepted {
				found = false
			}
			if found {
				options := relaytor.SessionOptions{}
				if _, ok := node.client.(checkpointClient); ok {
					options.StatePath = node.checkpointPath("incoming", inviteKey)
				}
				session, acceptErr := node.client.Accept(ctx, call.Invite, options)
				if acceptErr == nil {
					acceptedInvites[inviteKey] = time.Now()
					if options.StatePath != "" {
						go node.serveCheckpoint(session, options.StatePath)
					} else {
						go node.serveSession(session)
					}
				} else {
					node.report(acceptErr)
				}
			}
		}
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pollTicker.C:
		case <-refreshTicker.C:
			for invite, acceptedAt := range acceptedInvites {
				if time.Since(acceptedAt) > 15*time.Minute {
					delete(acceptedInvites, invite)
				}
			}
			if err := node.AnnounceAll(ctx); err != nil {
				node.report(fmt.Errorf("refresh provider records: %w", err))
			}
		}
	}
}
func (node *Node) report(err error) {
	if err != nil && node.OnError != nil {
		node.OnError(err)
	}
}
func (node *Node) serveSession(session *relaytor.Session) {
	defer session.Close()
	_ = node.serveBlockStream(session)
}

// serveBlockStream implements the one-request raw-block exchange protocol over
// an established Relaytor stream. It deliberately accepts a stream interface,
// so protocol behavior can be tested without bypassing Relaytor in production.
func (node *Node) serveBlockStream(stream io.ReadWriteCloser) error {
	reader := bufio.NewReader(stream)
	var request struct {
		Name   string `json:"name"`
		Action string `json:"action"`
		CID    string `json:"cid"`
	}
	if err := decodeJSONLine(reader, &request); err != nil {
		return err
	}
	if request.Action == "ipns/resolve" {
		record, err := naming.Read(node.store.Directory(), request.Name)
		if err != nil {
			return err
		}
		return json.NewEncoder(stream).Encode(record)
	}
	if request.Action == "bitswap/1.2" {
		return exchange.ServeRequest(reader, stream, node.store)
	}
	if request.Action == replicaStatusProtocol {
		return node.serveReplicaStatusRequest(stream, request.CID)
	}
	identifier, err := cid.Decode(request.CID)
	if err != nil || request.Action != "get" {
		_ = json.NewEncoder(stream).Encode(map[string]any{"ok": false, "error": "invalid block request"})
		return errors.New("invalid block request")
	}
	block, err := node.store.Get(identifier)
	if err != nil {
		_ = json.NewEncoder(stream).Encode(map[string]any{"ok": false, "error": "block not found"})
		return err
	}
	if len(block.Data) > maxBlockSize {
		_ = json.NewEncoder(stream).Encode(map[string]any{"ok": false, "error": "block exceeds transfer limit"})
		return errors.New("block exceeds transfer limit")
	}
	header := struct {
		OK       bool   `json:"ok"`
		CID      string `json:"cid"`
		Size     uint64 `json:"size"`
		Provider string `json:"provider"`
	}{true, block.CID.String(), uint64(len(block.Data)), node.peerID}
	if err := json.NewEncoder(stream).Encode(header); err != nil {
		return err
	}
	_, err = stream.Write(block.Data)
	return err
}

func decodeJSONLine(reader *bufio.Reader, target any) error {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > maxFrameSize {
			return errors.New("network request header too large")
		}
		line = append(line, fragment...)
		if err == nil {
			break
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
	return json.Unmarshal(bytes.TrimSpace(line), target)
}
