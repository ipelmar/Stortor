package bettoripfs

import (
	"errors"
	"sync"
)

// Store is the minimal local block store used by the first node milestone.
type Store interface {
	Put(Block) error
	Get(CID) (Block, error)
}

type MemoryStore struct {
	mutex  sync.RWMutex
	blocks map[CID]Block
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{blocks: make(map[CID]Block)} }
func (store *MemoryStore) Put(block Block) error {
	if err := block.Verify(); err != nil {
		return err
	}
	store.mutex.Lock()
	defer store.mutex.Unlock()
	block.Data = append([]byte(nil), block.Data...)
	store.blocks[block.CID] = block
	return nil
}
func (store *MemoryStore) Get(cid CID) (Block, error) {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	block, ok := store.blocks[cid]
	if !ok {
		return Block{}, errors.New("block not found")
	}
	block.Data = append([]byte(nil), block.Data...)
	return block, nil
}
