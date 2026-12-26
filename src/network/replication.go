package network

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/ipelmar/Relaytor/src/relaytor"
	"github.com/ipelmar/stortor/src/retention"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

const replicationProtocol = "stortor/replicate-v1"
const replicaStatusProtocol = "stortor/replica-status-v1"
const replicationCapacityKey = "replication-capacity-v1"
const maximumConcurrentReplicas = 2

type replicaReceipt struct {
	OK           bool   `json:"ok"`
	CID          string `json:"cid,omitempty"`
	BettorPeerID string `json:"bettor_peer_id,omitempty"`
	Error        string `json:"error,omitempty"`
}

type ReplicaStatus struct {
	BettorPeerID string `json:"bettor_peer_id"`
	Online       bool   `json:"online"`
	Pinned       bool   `json:"pinned"`
	Error        string `json:"error,omitempty"`
}

type replicaStatusReply struct {
	CID          string `json:"cid"`
	BettorPeerID string `json:"bettor_peer_id"`
	Pinned       bool   `json:"pinned"`
	Error        string `json:"error,omitempty"`
}

// EnableReplication opts this node in to remote replica requests.
func (node *Node) EnableReplication(maximumBytes int64) error {
	if maximumBytes < 1 {
		return errors.New("replication byte limit must be positive")
	}
	node.maxReplicaBytes = maximumBytes
	node.replicaSlots = make(chan struct{}, maximumConcurrentReplicas)
	return nil
}

// RequestReplica asks an advertised StorTor node to fetch and pin a DAG.
func (node *Node) RequestReplica(ctx context.Context, identifier cid.Cid, peerID string) error {
	if _, err := retention.ReachableBlocks(identifier, node.store); err != nil {
		return fmt.Errorf("source DAG is incomplete: %w", err)
	}
	providers, err := node.client.FindProviders(ctx, replicationCapacityKey)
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
		return fmt.Errorf("Bettor peer %s does not advertise replication capacity", peerID)
	}
	session, err := node.client.Call(ctx, selected.RelaytorContactID, relaytor.SessionOptions{})
	if err != nil {
		return err
	}
	defer session.Close()
	if session.PeerID != selected.RelaytorContactID {
		return errors.New("Relaytor authenticated a different replica node")
	}
	request := map[string]string{"action": replicationProtocol, "cid": identifier.String()}
	if err := json.NewEncoder(session).Encode(request); err != nil {
		return err
	}
	var receipt replicaReceipt
	if err := json.NewDecoder(io.LimitReader(session, 4096)).Decode(&receipt); err != nil {
		return err
	}
	if !receipt.OK || receipt.CID != identifier.String() || receipt.BettorPeerID != selected.BettorPeerID {
		if receipt.Error == "" {
			receipt.Error = "replica returned an invalid receipt"
		}
		return errors.New(receipt.Error)
	}
	return nil
}

func (node *Node) AnnounceReplicationCapacity(ctx context.Context) error {
	if node.maxReplicaBytes < 1 {
		return nil
	}
	providers, err := node.client.FindProviders(ctx, replicationCapacityKey)
	if err != nil && !errors.Is(err, relaytor.ErrNoProvidersFound) {
		return err
	}
	for index, provider := range providers {
		if provider.BettorPeerID == node.peerID {
			providers[index].RelaytorContactID = node.contactID
			return node.client.AdvertiseProviders(ctx, replicationCapacityKey, providers)
		}
	}
	providers = append(providers, relaytor.Provider{BettorPeerID: node.peerID, RelaytorContactID: node.contactID})
	return node.client.AdvertiseProviders(ctx, replicationCapacityKey, providers)
}

func (node *Node) ListReplicas(ctx context.Context, identifier cid.Cid) ([]ReplicaStatus, error) {
	providers, err := node.client.FindProviders(ctx, identifier.String())
	if err != nil {
		if errors.Is(err, relaytor.ErrNoProvidersFound) {
			return []ReplicaStatus{}, nil
		}
		return nil, err
	}
	statuses := make([]ReplicaStatus, 0, len(providers))
	seen := make(map[string]bool)
	for _, provider := range providers {
		if provider.BettorPeerID == "" || seen[provider.BettorPeerID] {
			continue
		}
		seen[provider.BettorPeerID] = true
		status := ReplicaStatus{BettorPeerID: provider.BettorPeerID}
		if provider.BettorPeerID == node.peerID {
			status.Online = true
			status.Pinned, err = node.store.IsPinned(identifier)
			if err == nil && status.Pinned {
				_, err = retention.ReachableBlocks(identifier, node.store)
			}
			if err != nil {
				status.Error = err.Error()
			}
			statuses = append(statuses, status)
			continue
		}
		session, callError := node.client.Call(ctx, provider.RelaytorContactID, relaytor.SessionOptions{})
		if callError != nil {
			status.Error = callError.Error()
			statuses = append(statuses, status)
			continue
		}
		if session.PeerID != provider.RelaytorContactID {
			status.Error = "Relaytor authenticated a different provider"
			_ = session.Close()
			statuses = append(statuses, status)
			continue
		}
		status.Online = true
		request := map[string]string{"action": replicaStatusProtocol, "cid": identifier.String()}
		if writeError := json.NewEncoder(session).Encode(request); writeError != nil {
			status.Error = writeError.Error()
		} else {
			var response replicaStatusReply
			if readError := json.NewDecoder(io.LimitReader(session, 4096)).Decode(&response); readError != nil {
				status.Error = readError.Error()
			} else if response.Error != "" {
				status.Error = response.Error
			} else if response.CID != identifier.String() || response.BettorPeerID != provider.BettorPeerID {
				status.Error = "replica returned a status for a different CID"
			} else {
				status.Pinned = response.Pinned
			}
		}
		_ = session.Close()
		statuses = append(statuses, status)
	}
	return statuses, nil
}

func (node *Node) serveReplicaStatusRequest(stream io.Writer, identifierText string) error {
	response := replicaStatusReply{}
	identifier, err := cid.Decode(identifierText)
	if err != nil {
		response.Error = "invalid CID"
	} else {
		response.CID = identifier.String()
		response.BettorPeerID = node.peerID
		response.Pinned, err = node.store.IsPinned(identifier)
		if err == nil && response.Pinned {
			_, err = retention.ReachableBlocks(identifier, node.store)
		}
		if err != nil {
			response.Error = err.Error()
		}
	}
	return json.NewEncoder(stream).Encode(response)
}

func (node *Node) serveReplicationRequest(ctx context.Context, stream io.Writer, authenticatedContact relaytor.ContactID, identifierText string) error {
	receipt := replicaReceipt{}
	writeReceipt := func() error { return json.NewEncoder(stream).Encode(receipt) }
	if node.maxReplicaBytes < 1 {
		receipt.Error = "this StorTor node does not accept replica requests"
		return writeReceipt()
	}
	select {
	case node.replicaSlots <- struct{}{}:
		defer func() { <-node.replicaSlots }()
	default:
		receipt.Error = "this StorTor node is at its replica limit"
		return writeReceipt()
	}
	identifier, err := cid.Decode(identifierText)
	if err != nil {
		receipt.Error = "invalid CID"
		return writeReceipt()
	}
	provider := relaytor.Provider{BettorPeerID: string(authenticatedContact), RelaytorContactID: authenticatedContact}
	if err := node.fetchAndPinReplica(ctx, identifier, provider); err != nil {
		receipt.Error = err.Error()
		return writeReceipt()
	}
	receipt.OK = true
	receipt.CID = identifier.String()
	receipt.BettorPeerID = node.peerID
	_ = node.Announce(ctx, identifier)
	return writeReceipt()
}

func (node *Node) fetchAndPinReplica(ctx context.Context, identifier cid.Cid, provider relaytor.Provider) error {
	visited := make(map[string]bool)
	var totalBytes int64
	var fetch func(cid.Cid) error
	fetch = func(current cid.Cid) error {
		key := current.String()
		if visited[key] {
			return nil
		}
		visited[key] = true
		block, err := node.store.Get(current)
		if err != nil {
			block, err = node.fetchBlockFromProvider(ctx, current, provider)
			if err != nil {
				return err
			}
		}
		blockBytes := int64(len(block.Data))
		if blockBytes > node.maxReplicaBytes-totalBytes {
			return fmt.Errorf("replica exceeds this node's %d byte limit", node.maxReplicaBytes)
		}
		if err := node.store.Put(block); err != nil {
			return err
		}
		totalBytes += blockBytes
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
	if err := fetch(identifier); err != nil {
		return err
	}
	if _, err := retention.ReachableBlocks(identifier, node.store); err != nil {
		return err
	}
	return node.store.Pin(identifier)
}
