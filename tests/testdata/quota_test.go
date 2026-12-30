package stortor_test

import (
	"errors"
	stortor "github.com/ipelmar/stortor/src"
	"sync"
	"testing"
)

func TestQuotaAcrossIndependentStores(t *testing.T) {
	directory := t.TempDir()
	first, err := stortor.OpenFileStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.SetQuota(32); err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	for i := 0; i < 16; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			store, err := stortor.OpenFileStore(directory)
			if err != nil {
				t.Error(err)
				return
			}
			data := make([]byte, 16)
			data[0] = byte(i)
			if err = store.Put(stortor.NewBlock(data)); err != nil && !errors.Is(err, stortor.ErrQuotaExceeded) {
				t.Error(err)
			}
		}(i)
	}
	workers.Wait()
	usage, err := first.StorageUsage()
	if err != nil {
		t.Fatal(err)
	}
	if usage.UsedBytes != 32 {
		t.Fatalf("usage=%+v", usage)
	}
	if err = first.SetQuota(31); err == nil {
		t.Fatal("accepted quota below usage")
	}
	if err = first.SetQuota(0); err != nil {
		t.Fatal(err)
	}
	if err = first.Put(stortor.NewBlock([]byte("new after removing quota"))); err != nil {
		t.Fatal(err)
	}
}
