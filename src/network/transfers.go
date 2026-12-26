package network

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipelmar/stortor/src/unixfs"
	"github.com/ipfs/go-cid"
)

type TransferState string

const (
	TransferQueued   TransferState = "queued"
	TransferRunning  TransferState = "running"
	TransferPaused   TransferState = "paused"
	TransferComplete TransferState = "complete"
	TransferFailed   TransferState = "failed"
)

type TransferProgress struct {
	CID               string        `json:"cid"`
	State             TransferState `json:"state"`
	ProviderBettorIDs []string      `json:"provider_bettor_ids"`
	BlocksComplete    int           `json:"blocks_complete"`
	BlocksTotal       int           `json:"blocks_total"`
	BytesComplete     int64         `json:"bytes_complete"`
	BytesTotal        int64         `json:"bytes_total"`
	UpdatedAt         time.Time     `json:"updated_at"`
	Error             string        `json:"error,omitempty"`
}

type transferJob struct {
	progress TransferProgress
	cancel   context.CancelFunc
	done     chan struct{}
	counted  map[string]bool
}

// TransferManager persists block-level completion after each verified CID so a
// later retry can skip blocks already present in the repository.
type TransferManager struct {
	node  *Node
	store *stortor.FileStore
	mutex sync.RWMutex
	jobs  map[string]*transferJob
}

func NewTransferManager(node *Node, store *stortor.FileStore) *TransferManager {
	return &TransferManager{node: node, store: store, jobs: make(map[string]*transferJob)}
}

func (manager *TransferManager) Start(parent context.Context, identifier cid.Cid, preferredPeerID string) (TransferProgress, error) {
	key := identifier.String()
	manager.mutex.Lock()
	if existing := manager.jobs[key]; existing != nil && (existing.progress.State == TransferQueued || existing.progress.State == TransferRunning) {
		progress := cloneProgress(existing.progress)
		manager.mutex.Unlock()
		return progress, errors.New("transfer is already active")
	}
	ctx, cancel := context.WithCancel(parent)
	job := &transferJob{progress: TransferProgress{CID: key, State: TransferQueued, UpdatedAt: time.Now()}, cancel: cancel, done: make(chan struct{})}
	manager.jobs[key] = job
	initialProgress := cloneProgress(job.progress)
	manager.mutex.Unlock()
	go manager.run(ctx, job, identifier, preferredPeerID)
	return initialProgress, nil
}

func (manager *TransferManager) Get(identifier string) (TransferProgress, bool) {
	manager.mutex.RLock()
	defer manager.mutex.RUnlock()
	job, ok := manager.jobs[identifier]
	if !ok {
		return TransferProgress{}, false
	}
	return cloneProgress(job.progress), true
}

func (manager *TransferManager) Pause(identifier string) bool {
	manager.mutex.Lock()
	defer manager.mutex.Unlock()
	job := manager.jobs[identifier]
	if job == nil || job.progress.State != TransferRunning && job.progress.State != TransferQueued {
		return false
	}
	job.progress.State = TransferPaused
	job.progress.UpdatedAt = time.Now()
	job.cancel()
	return true
}

func (manager *TransferManager) run(ctx context.Context, job *transferJob, root cid.Cid, preferredPeerID string) {
	defer close(job.done)
	defer job.cancel()
	providers, err := manager.node.client.FindProviders(ctx, root.String())
	if err != nil {
		manager.finish(job, TransferFailed, err)
		return
	}
	unique := make([]relaytor.Provider, 0, len(providers))
	seenProviders := make(map[string]bool)
	for _, provider := range providers {
		if !seenProviders[provider.BettorPeerID] && provider.BettorPeerID != "" {
			unique = append(unique, provider)
			seenProviders[provider.BettorPeerID] = true
		}
	}
	if len(unique) == 0 {
		manager.finish(job, TransferFailed, errors.New("no providers advertised this CID"))
		return
	}
	if preferredPeerID != "" {
		selected := -1
		for index, provider := range unique {
			if provider.BettorPeerID == preferredPeerID {
				selected = index
				break
			}
		}
		if selected < 0 {
			manager.finish(job, TransferFailed, errors.New("requested provider does not advertise this CID"))
			return
		}
		preferred := unique[selected]
		unique = append([]relaytor.Provider{preferred}, append(unique[:selected], unique[selected+1:]...)...)
	}
	manager.mutex.Lock()
	if job.progress.State == TransferPaused {
		manager.mutex.Unlock()
		return
	}
	if err := ctx.Err(); err != nil {
		job.progress.State = TransferPaused
		job.progress.Error = err.Error()
		job.progress.UpdatedAt = time.Now()
		manager.mutex.Unlock()
		return
	}
	job.progress.State = TransferRunning
	job.progress.UpdatedAt = time.Now()
	for _, provider := range unique {
		job.progress.ProviderBettorIDs = append(job.progress.ProviderBettorIDs, provider.BettorPeerID)
	}
	manager.mutex.Unlock()
	var lastError error
	for _, provider := range unique {
		if ctx.Err() != nil {
			manager.finish(job, TransferPaused, ctx.Err())
			return
		}
		if err := manager.fetchDAG(ctx, job, root, provider, make(map[string]bool)); err == nil {
			manager.finish(job, TransferComplete, nil)
			return
		} else {
			lastError = err
		}
	}
	manager.finish(job, TransferFailed, fmt.Errorf("all providers failed: %w", lastError))
}

func (manager *TransferManager) fetchDAG(ctx context.Context, job *transferJob, identifier cid.Cid, provider relaytor.Provider, visited map[string]bool) error {
	if visited[identifier.String()] {
		return nil
	}
	visited[identifier.String()] = true
	if err := ctx.Err(); err != nil {
		return err
	}
	block, err := manager.store.Get(identifier)
	if err != nil {
		block, err = manager.node.fetchFromProvider(ctx, identifier, provider)
		if err != nil {
			return err
		}
	}
	children, err := unixfs.ChildCIDs(block)
	if err != nil {
		return err
	}
	manager.mutex.Lock()
	if job.counted == nil {
		job.counted = make(map[string]bool)
	}
	if !job.counted[identifier.String()] {
		job.counted[identifier.String()] = true
		job.progress.BlocksTotal++
		job.progress.BytesTotal += int64(len(block.Data))
		job.progress.BlocksComplete++
		job.progress.BytesComplete += int64(len(block.Data))
	}
	job.progress.UpdatedAt = time.Now()
	manager.mutex.Unlock()
	for _, child := range children {
		if err := manager.fetchDAG(ctx, job, child, provider, visited); err != nil {
			return err
		}
	}
	return nil
}

func (manager *TransferManager) finish(job *transferJob, state TransferState, err error) {
	manager.mutex.Lock()
	defer manager.mutex.Unlock()
	if job.progress.State == TransferPaused {
		return
	}
	job.progress.State = state
	job.progress.UpdatedAt = time.Now()
	if err != nil {
		job.progress.Error = err.Error()
	}
}

func cloneProgress(progress TransferProgress) TransferProgress {
	progress.ProviderBettorIDs = append([]string(nil), progress.ProviderBettorIDs...)
	return progress
}
