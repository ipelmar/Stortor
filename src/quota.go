package stortor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

var ErrQuotaExceeded = errors.New("block storage quota exceeded; unpin and collect unwanted content or raise the quota")

type StorageUsage struct {
	LimitBytes int64 `json:"limit_bytes"`
	UsedBytes  int64 `json:"used_bytes"`
}

func (store *FileStore) storageLock() (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(store.root, "storage.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}
func (store *FileStore) usage() (StorageUsage, error) {
	var usage StorageUsage
	data, err := os.ReadFile(filepath.Join(store.root, "quota.json"))
	if err == nil {
		if err = json.Unmarshal(data, &usage); err != nil {
			return usage, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return usage, err
	}

	usage.UsedBytes, err = store.blockUsage()
	return usage, err
}

func (store *FileStore) blockUsage() (int64, error) {
	var bytes int64
	directory, err := os.Open(filepath.Join(store.root, "blocks"))
	if err != nil {
		return 0, err
	}
	defer directory.Close()
	entries, err := directory.ReadDir(-1)
	if err != nil {
		return 0, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, err
		}
		bytes += info.Size()
	}
	return bytes, nil
}

func (store *FileStore) StorageUsage() (StorageUsage, error) {
	lock, err := store.storageLock()
	if err != nil {
		return StorageUsage{}, err
	}
	defer lock.Close()
	return store.usage()
}
func (store *FileStore) SetQuota(limit int64) error {
	if limit < 0 {
		return errors.New("quota must be nonnegative; zero means unlimited")
	}
	lock, err := store.storageLock()
	if err != nil {
		return err
	}
	defer lock.Close()
	usage, err := store.usage()
	if err != nil {
		return err
	}
	if limit > 0 && usage.UsedBytes > limit {
		return errors.New("quota is below current block usage")
	}
	return WriteRepositoryJSON(filepath.Join(store.root, "quota.json"), StorageUsage{LimitBytes: limit})
}

// WriteRepositoryJSON commits metadata by sync and atomic rename.
func WriteRepositoryJSON(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".metadata-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = json.NewEncoder(file).Encode(value); err == nil {
		err = file.Sync()
	}
	closeError := file.Close()
	if err != nil {
		return err
	}
	if closeError != nil {
		return closeError
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// Avoid enumerating the repository when no quota is configured.
func (store *FileStore) checkQuota(bytes int64) error {
	data, err := os.ReadFile(filepath.Join(store.root, "quota.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var quota StorageUsage
	if err = json.Unmarshal(data, &quota); err != nil {
		return err
	}
	if quota.LimitBytes == 0 {
		return nil
	}
	used, err := store.blockUsage()
	if err != nil {
		return err
	}
	if bytes > quota.LimitBytes-used {
		return ErrQuotaExceeded
	}
	return nil
}
