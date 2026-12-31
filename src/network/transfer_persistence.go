package network

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	stortor "github.com/ipelmar/stortor/src"
	"github.com/ipfs/go-cid"
)

type savedTransfer struct {
	Progress  TransferProgress `json:"progress"`
	Preferred string           `json:"preferred"`
	Resume    bool             `json:"resume"`
}

func (manager *TransferManager) persist(job *transferJob) error {
	return stortor.WriteRepositoryJSON(filepath.Join(manager.store.Directory(), "transfers", job.progress.CID+".json"), savedTransfer{job.progress, job.preferred, job.resume})
}

// Restore loads terminal states and schedules only jobs that were active at shutdown.
func (manager *TransferManager) Restore(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(manager.store.Directory(), "transfers"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	type record struct {
		identifier cid.Cid
		savedTransfer
	}
	records := make([]record, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manager.store.Directory(), "transfers", entry.Name()))
		if err != nil {
			return fmt.Errorf("restore transfer %s: %w", entry.Name(), err)
		}
		var saved savedTransfer
		if err = json.Unmarshal(data, &saved); err != nil {
			return fmt.Errorf("restore transfer %s: %w", entry.Name(), err)
		}
		identifier, err := cid.Decode(saved.Progress.CID)
		if err != nil {
			return fmt.Errorf("restore transfer %s: %w", entry.Name(), err)
		}
		if entry.Name() != identifier.String()+".json" {
			return fmt.Errorf("transfer record %s does not match CID %s", entry.Name(), identifier)
		}
		records = append(records, record{identifier, saved})
	}
	// Validate the whole journal before starting workers. A failed restore
	// must not leave workers behind on a manager the daemon will discard.
	for _, saved := range records {
		identifier := saved.identifier
		manager.mutex.Lock()
		_, exists := manager.jobs[identifier.String()]
		manager.mutex.Unlock()
		if exists {
			continue
		}
		if saved.Resume {
			if _, err = manager.Start(ctx, identifier, saved.Preferred); err != nil {
				return err
			}
		} else {
			done := make(chan struct{})
			close(done)
			manager.mutex.Lock()
			manager.jobs[identifier.String()] = &transferJob{progress: saved.Progress, preferred: saved.Preferred, done: done}
			manager.mutex.Unlock()
		}
	}
	return nil
}

// RetryInterrupted preserves download intent across temporary network outages.
func (manager *TransferManager) RetryInterrupted(ctx context.Context) {
	manager.mutex.RLock()
	type retryCandidate struct {
		job        *transferJob
		identifier string
		preferred  string
	}
	var retry []retryCandidate
	for _, job := range manager.jobs {
		if !job.resume {
			continue
		}
		select {
		case <-job.done:
			retry = append(retry, retryCandidate{job, job.progress.CID, job.preferred})
		default:
		}
	}
	manager.mutex.RUnlock()
	for _, saved := range retry {
		if ctx.Err() != nil {
			return
		}
		id, err := cid.Decode(saved.identifier)
		if err == nil {
			_, _ = manager.start(ctx, id, saved.preferred, saved.job)
		}
	}
}
