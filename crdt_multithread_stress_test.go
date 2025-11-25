package bmdb

import (
	"os"
	"strconv"
	"sync"
	"testing"
)

// TestCRDTMultiThreadStress runs many concurrent goroutines that perform
// RPush operations against the same DB instance to exercise multithreaded
// write paths and ensure correctness under concurrency.
func TestCRDTMultiThreadStress(t *testing.T) {
	base := "./tmp/crdt_mt"
	_ = os.RemoveAll(base)
	defer os.RemoveAll(base)

	opt := DefaultOptions
	opt.Dir = base
	opt.EnableCRDT = true
	opt.CRDTDir = base + "/crdt"
	opt.CRDTSyncOnAppend = false

	db, err := Open(opt)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureList, "lst")
	}); err != nil {
		t.Fatalf("new bucket: %v", err)
	}

	workers := 10
	opsPer := 100
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < opsPer; j++ {
				if err := db.Update(func(tx *Tx) error {
					return tx.RPush("lst", []byte("lst"), []byte(strconv.Itoa(id)+"-"+strconv.Itoa(j)))
				}); err != nil {
					t.Errorf("worker %d write error: %v", id, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	// quick sanity: ensure snapshot contains at least the number we inserted
	m := db.CrdtManager()
	snaps, err := m.SnapshotAll()
	if err != nil {
		t.Fatalf("snapshot all: %v", err)
	}
	// crude count
	count := 0
	for _, data := range snaps {
		if len(data) >= 4 {
			n := int(uint32(data[0])<<24 | uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3]))
			count += n
		}
	}
	expect := workers * opsPer
	if count < expect {
		t.Fatalf("expected >=%d entries, got %d", expect, count)
	}
}
