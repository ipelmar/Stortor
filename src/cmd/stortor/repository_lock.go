package main

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func lockRepository(directory string, exclusive bool) (func(), error) {
	file, err := os.OpenFile(filepath.Join(directory, "repository.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	operation := syscall.LOCK_SH
	if exclusive {
		operation = syscall.LOCK_EX
	}
	if err := syscall.Flock(int(file.Fd()), operation|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("repository busy; stop serving before garbage collection: %w", err)
	}
	return func() { _ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN); _ = file.Close() }, nil
}
