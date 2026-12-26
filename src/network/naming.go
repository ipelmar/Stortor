package network

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/ipelmar/Relaytor/src/relaytor"
	"github.com/ipelmar/bettor-ipfs/src/naming"
	"io"
)

func (node *Node) AnnouncePublishedNames(ctx context.Context) error {
	names, err := naming.PublishedNames(node.store.Directory())
	if err != nil {
		return err
	}
	for _, name := range names {
		identifier, err := naming.RoutingIdentifier(name)
		if err != nil {
			return err
		}
		if err := node.Announce(ctx, identifier); err != nil {
			return err
		}
	}
	return nil
}

func (node *Node) ResolveName(ctx context.Context, name, providerID string) (string, error) {
	identifier, err := naming.RoutingIdentifier(name)
	if err != nil {
		return "", err
	}
	providers, err := node.client.FindProviders(ctx, identifier.String())
	if err != nil {
		return "", err
	}
	for _, provider := range providers {
		if provider.BettorPeerID != providerID {
			continue
		}
		session, err := node.client.Call(ctx, provider.RelaytorContactID, relaytor.SessionOptions{})
		if err != nil {
			return "", err
		}
		defer session.Close()
		if session.PeerID != provider.RelaytorContactID {
			return "", errors.New("unexpected naming provider identity")
		}
		if err := json.NewEncoder(session).Encode(map[string]string{"action": "ipns/resolve", "name": name}); err != nil {
			return "", err
		}
		var record []byte
		if err := json.NewDecoder(io.LimitReader(session, 32768)).Decode(&record); err != nil {
			return "", err
		}
		return naming.Validate(name, record)
	}
	return "", errors.New("naming provider not found")
}
