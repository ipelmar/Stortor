package network

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/ipelmar/Relaytor/src/relaytor"
	"github.com/ipelmar/stortor/src/retention"
	"github.com/ipfs/go-cid"
)

const replicaStatusProtocol = "stortor/replica-status-v1"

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

// Replicate fetches a complete DAG and pins it locally.
func (node *Node) Replicate(ctx context.Context, identifier cid.Cid, sourcePeerID string) error {
	if err := node.FetchRecursive(ctx, identifier, sourcePeerID); err != nil {
		return err
	}
	if _, err := retention.ReachableBlocks(identifier, node.store); err != nil {
		return err
	}
	if err := node.store.Pin(identifier); err != nil {
		return err
	}
	return node.Announce(ctx, identifier)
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
				status.Error = "replica returned a status for a different identity or CID"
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
