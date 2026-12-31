package network

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ipelmar/Relaytor/src/relaytor"
	stortor "github.com/ipelmar/stortor/src"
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
	progress  TransferProgress
	cancel    context.CancelFunc
	done      chan struct{}
	counted   map[string]bool
	preferred string
	resume    bool
	providers []relaytor.Provider
}

// TransferManager persists block-level completion after each verified CID so a
// later retry can skip blocks already present in the repository.
type TransferManager struct {
	node          *Node
	store         *stortor.FileStore
	mutex         sync.RWMutex
	jobs          map[string]*transferJob
	slots         chan struct{}
	providerLocks sync.Map
}

func NewTransferManager(node *Node, store *stortor.FileStore) *TransferManager {
	return &TransferManager{node: node, store: store, jobs: make(map[string]*transferJob), slots: make(chan struct{}, 4)}
}

func (manager *TransferManager) Start(parent context.Context, identifier cid.Cid, preferredPeerID string) (TransferProgress, error) {
	return manager.start(parent, identifier, preferredPeerID, nil)
}

func (manager *TransferManager) start(parent context.Context, identifier cid.Cid, preferredPeerID string, retrying *transferJob) (TransferProgress, error) {

	key := identifier.String()
	manager.mutex.Lock()
	if retrying != nil && (manager.jobs[key] != retrying || !retrying.resume) {
		manager.mutex.Unlock()
		return TransferProgress{}, errors.New("transfer no longer scheduled for retry")
	}
	if existing := manager.jobs[key]; existing != nil && (existing.progress.State == TransferQueued || existing.progress.State == TransferRunning) {
		progress := cloneProgress(existing.progress)
		manager.mutex.Unlock()
		return progress, errors.New("transfer is already active")
	}
	ctx, cancel := context.WithCancel(parent)
	job := &transferJob{progress: TransferProgress{CID: key, State: TransferQueued, UpdatedAt: time.Now()}, cancel: cancel, done: make(chan struct{})}
	job.preferred = preferredPeerID
	job.resume = true
	if err := manager.persist(job); err != nil {
		cancel()
		manager.mutex.Unlock()
		return TransferProgress{}, err
	}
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
	if job == nil || (!job.resume && job.progress.State != TransferRunning && job.progress.State != TransferQueued) {
		return false
	}
	previous := job.progress
	wasResumable := job.resume
	job.resume = false
	job.progress.State = TransferPaused
	job.progress.UpdatedAt = time.Now()
	if err := manager.persist(job); err != nil {
		job.resume = wasResumable
		job.progress = previous
		return false
	}
	job.cancel()
	return true
}

func (manager *TransferManager) run(ctx context.Context, job *transferJob, root cid.Cid, preferredPeerID string) {
	defer close(job.done)
	defer job.cancel()

	providers, err := manager.node.client.FindProviders(ctx, root.String())
	if err != nil {
		if manager.completeFromCache(ctx, job, root) {
			return
		}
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
		if manager.completeFromCache(ctx, job, root) {
			return
		}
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
		if selected > 0 {
			preferred := unique[selected]
			copy(unique[1:selected+1], unique[:selected])
			unique[0] = preferred
		}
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
	job.providers = unique
	manager.mutex.Unlock()
	err = manager.fetchDAG(ctx, job, root, unique[0], make(map[string]bool))
	if err == nil {
		manager.finish(job, TransferComplete, nil)
	} else if ctx.Err() != nil {
		manager.finish(job, TransferPaused, ctx.Err())
	} else {
		manager.finish(job, TransferFailed, fmt.Errorf("fetch DAG: %w", err))
	}
}

func (manager *TransferManager) finish(job *transferJob, state TransferState, err error) {
	manager.mutex.Lock()
	defer manager.mutex.Unlock()
	if job.progress.State == TransferPaused {
		return
	}
	job.progress.State = state
	if state == TransferComplete || (state == TransferFailed && errors.Is(err, stortor.ErrQuotaExceeded)) {
		job.resume = false
	}
	job.progress.UpdatedAt = time.Now()
	if err != nil {
		job.progress.Error = err.Error()
	}
	if saveError := manager.persist(job); saveError != nil {
		job.progress.Error = "save transfer state: " + saveError.Error()
	}
}

func cloneProgress(progress TransferProgress) TransferProgress {
	progress.ProviderBettorIDs = append([]string(nil), progress.ProviderBettorIDs...)
	return progress
}

// A complete local DAG does not depend on keeping a provider online.
func (manager *TransferManager) completeFromCache(ctx context.Context, job *transferJob, root cid.Cid) bool {
	if err := manager.fetchDAG(ctx, job, root, relaytor.Provider{}, make(map[string]bool)); err != nil {
		return false
	}
	manager.finish(job, TransferComplete, nil)
	return true
}
