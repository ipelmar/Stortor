package stortor

import (
	"errors"
	"github.com/ipfs/go-cid"
	"os"
	"path/filepath"
	"sync"
)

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
func (store *MemoryStore) Get(identifier CID) (Block, error) {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	block, ok := store.blocks[identifier]
	if !ok {
		return Block{}, errors.New("block not found")
	}
	block.Data = append([]byte(nil), block.Data...)
	return block, nil
}

type FileStore struct {
	root  string
	mutex sync.RWMutex
}

func OpenFileStore(root string) (*FileStore, error) {
	if err := os.MkdirAll(filepath.Join(root, "blocks"), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "pins"), 0700); err != nil {
		return nil, err
	}
	return &FileStore{root: root}, nil
}
func (store *FileStore) blockPath(identifier CID) string {
	return filepath.Join(store.root, "blocks", identifier.String())
}
func (store *FileStore) Put(block Block) error {
	if err := block.Verify(); err != nil {
		return err
	}
	store.mutex.Lock()
	defer store.mutex.Unlock()
	lock, err := store.storageLock()
	if err != nil {
		return err
	}
	defer lock.Close()
	path := store.blockPath(block.CID)
	if data, err := os.ReadFile(path); err == nil {
		if existing := (Block{CID: block.CID, Data: data}); existing.Verify() == nil {
			return nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := store.checkQuota(int64(len(block.Data))); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".block-")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if _, err = file.Write(block.Data); err != nil {
		file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}
func (store *FileStore) Get(identifier CID) (Block, error) {
	store.mutex.RLock()
	data, err := os.ReadFile(store.blockPath(identifier))
	store.mutex.RUnlock()
	if err != nil {
		return Block{}, err
	}
	block := Block{CID: identifier, Data: data}
	if err := block.Verify(); err != nil {
		return Block{}, err
	}
	return block, nil
}
func (store *FileStore) Pin(identifier CID) error {
	if _, err := store.Get(identifier); err != nil {
		return err
	}
	path := filepath.Join(store.root, "pins", identifier.String())
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return file.Close()
}
func (store *FileStore) Unpin(identifier CID) error {
	err := os.Remove(filepath.Join(store.root, "pins", identifier.String()))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (store *FileStore) IsPinned(identifier CID) (bool, error) {
	_, err := os.Stat(filepath.Join(store.root, "pins", identifier.String()))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (store *FileStore) ListBlocks() ([]CID, error) {
	entries, err := os.ReadDir(filepath.Join(store.root, "blocks"))
	if err != nil {
		return nil, err
	}
	result := make([]CID, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		identifier, err := cid.Decode(entry.Name())
		if err != nil {
			continue
		}
		result = append(result, identifier)
	}
	return result, nil
}

// Directory returns the repository's local storage directory.
func (store *FileStore) Directory() string { return store.root }
