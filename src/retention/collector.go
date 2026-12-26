// Package retention implements recursive pin reachability and garbage collection.
package retention

import (
	"fmt"
	bettoripfs "github.com/ipelmar/bettor-ipfs/src"
	"github.com/ipelmar/bettor-ipfs/src/unixfs"
	"github.com/ipfs/go-cid"
	"os"
	"path/filepath"
)

// ReachableBlocks verifies the entire DAG before returning its retention set.
func ReachableBlocks(root cid.Cid, repository *bettoripfs.FileStore) (map[string]bool, error) {
	reachable := make(map[string]bool)
	pending := []cid.Cid{root}
	for len(pending) > 0 {
		identifier := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if reachable[identifier.String()] {
			continue
		}
		block, err := repository.Get(identifier)
		if err != nil {
			return nil, err
		}
		children, err := unixfs.ChildCIDs(block)
		if err != nil {
			return nil, err
		}
		reachable[identifier.String()] = true
		pending = append(pending, children...)
	}
	return reachable, nil
}

// Collect removes unpinned blocks only after all pinned DAGs have been verified.
// The caller must hold the repository's exclusive process lock.
func Collect(directory string, repository *bettoripfs.FileStore, dryRun bool) ([]cid.Cid, error) {
	entries, err := os.ReadDir(filepath.Join(directory, "pins"))
	if err != nil {
		return nil, err
	}
	retained := make(map[string]bool)
	for _, entry := range entries {
		identifier, err := cid.Decode(entry.Name())
		if err != nil {
			return nil, fmt.Errorf("invalid pin %q: %w", entry.Name(), err)
		}
		reachable, err := ReachableBlocks(identifier, repository)
		if err != nil {
			return nil, fmt.Errorf("incomplete pinned DAG %s: %w", identifier, err)
		}
		for key := range reachable {
			retained[key] = true
		}
	}
	identifiers, err := repository.ListBlocks()
	if err != nil {
		return nil, err
	}
	removed := make([]cid.Cid, 0)
	for _, identifier := range identifiers {
		if retained[identifier.String()] {
			continue
		}
		if !dryRun {
			if err := os.Remove(filepath.Join(directory, "blocks", identifier.String())); err != nil {
				return removed, err
			}
		}
		removed = append(removed, identifier)
	}
	return removed, nil
}
