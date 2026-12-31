package network

import (
	"context"
	"errors"
	stortor "github.com/ipelmar/stortor/src"
	"sync"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

func (manager *TransferManager) fetchDAG(ctx context.Context, job *transferJob, root cid.Cid, provider relaytor.Provider, visited map[string]bool) error {
	queue := []cid.Cid{root}
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch := []cid.Cid{}
		for len(queue) > 0 && len(batch) < 4 {
			id := queue[0]
			queue = queue[1:]
			if visited[id.String()] {
				continue
			}
			visited[id.String()] = true
			batch = append(batch, id)
		}
		children := make([][]cid.Cid, len(batch))
		failures := make([]error, len(batch))
		var workers sync.WaitGroup
		for index, id := range batch {
			workers.Add(1)
			go func(index int, id cid.Cid) {
				defer workers.Done()
				selected := provider
				if len(job.providers) > 0 {
					selected = job.providers[index%len(job.providers)]
				}
				children[index], failures[index] = manager.fetchBlock(ctx, job, id, selected)
			}(index, id)
		}
		workers.Wait()
		for index, err := range failures {
			if err != nil {
				return err
			}
			queue = append(queue, children[index]...)
		}
	}
	return nil
}
func (manager *TransferManager) fetchBlock(ctx context.Context, job *transferJob, id cid.Cid, provider relaytor.Provider) ([]cid.Cid, error) {
	block, err := manager.store.Get(id)
	if err != nil {
		if provider.BettorPeerID == "" && len(job.providers) == 0 {
			return nil, err
		}
		candidates := []relaytor.Provider{provider}
		for _, candidate := range job.providers {
			if candidate.BettorPeerID != provider.BettorPeerID {
				candidates = append(candidates, candidate)
			}
		}
		for _, candidate := range candidates {
			key := candidate.BettorPeerID
			if candidate.RelaytorContactID != "" {
				key = string(candidate.RelaytorContactID)
			}
			lock, _ := manager.providerLocks.LoadOrStore(key, make(chan struct{}, 1))
			gate := lock.(chan struct{})
			select {
			case gate <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case manager.slots <- struct{}{}:
			case <-ctx.Done():
				<-gate
				return nil, ctx.Err()
			}
			block, err = manager.node.fetchFromProvider(ctx, id, candidate)
			<-manager.slots
			<-gate
			if errors.Is(err, stortor.ErrQuotaExceeded) {
				return nil, err
			}
			if err == nil {
				break
			}
		}
		if err != nil {
			return nil, err
		}
	}
	children, err := unixfs.ChildCIDs(block)
	if err != nil {
		return nil, err
	}
	manager.mutex.Lock()
	defer manager.mutex.Unlock()
	job.progress.UpdatedAt = time.Now()
	if job.counted == nil {
		job.counted = make(map[string]bool)
	}
	if !job.counted[id.String()] {
		job.counted[id.String()] = true
		job.progress.BlocksComplete++
		job.progress.BlocksTotal++
		job.progress.BytesComplete += int64(len(block.Data))
		job.progress.BytesTotal += int64(len(block.Data))
	}
	return children, nil
}
