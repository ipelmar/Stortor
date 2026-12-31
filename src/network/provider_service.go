package network

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
)

const providerAcceptLimit = 4
const providerSessionLimit = 8

type providerCallResult struct {
	invite relaytor.Invite
	err    error
}

func (node *Node) Serve(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	if client, ok := node.client.(checkpointClient); ok {
		node.resumeProviders(ctx, client)
	}
	workers.Go(func() { node.refreshProviders(ctx) })
	ticker := time.NewTicker(incomingPollInterval)
	defer ticker.Stop()
	results := make(chan providerCallResult, providerAcceptLimit)
	sessionSlots := make(chan struct{}, providerSessionLimit)
	active := make(map[relaytor.Invite]bool)
	handled := make(map[relaytor.Invite]time.Time)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result := <-results:
			delete(active, result.invite)
			handled[result.invite] = time.Now().Add(15 * time.Second)
			if result.err == nil {
				handled[result.invite] = time.Now().Add(3 * time.Minute)
			} else if ctx.Err() == nil {
				node.report(result.err)
			}
		case <-ticker.C:
			for invite, until := range handled {
				if !time.Now().Before(until) {
					delete(handled, invite)
				}
			}
			if len(active) >= providerAcceptLimit || len(sessionSlots) >= cap(sessionSlots) {
				continue
			}
			poll, stopPoll := context.WithTimeout(ctx, 5*time.Second)
			call, found, err := node.client.Incoming(poll)
			stopPoll()
			if err != nil || !found || active[call.Invite] || !handled[call.Invite].IsZero() {
				continue
			}
			active[call.Invite] = true
			sessionSlots <- struct{}{}
			workers.Go(func() {
				defer func() { <-sessionSlots }()
				options := relaytor.SessionOptions{
					MinimumPathsPerDirection: 1,
					Recovery:                 relaytor.RecoveryOptions{SetupTimeout: 30 * time.Second},
				}
				if _, ok := node.client.(checkpointClient); ok {
					options.StatePath = node.checkpointPath("incoming", string(call.Invite))
				}
				session, err := node.client.Accept(ctx, call.Invite, options)
				select {
				case results <- providerCallResult{invite: call.Invite, err: err}:
				case <-ctx.Done():
					if session != nil {
						_ = session.Suspend()
					}
					return
				}
				if err != nil {
					return
				}
				if options.StatePath != "" {
					node.serveCheckpoint(session, options.StatePath)
				} else {
					node.serveSession(session)
				}
			})
		}
	}
}

func (node *Node) refreshProviders(ctx context.Context) {
	ticker := time.NewTicker(providerRefreshInterval)
	defer ticker.Stop()
	for {
		if err := node.AnnounceAll(ctx); err != nil && ctx.Err() == nil {
			node.report(fmt.Errorf("refresh provider records: %w", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
