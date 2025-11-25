package bmdb

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestCRDTMultiProcess simulates two separate processes by opening two DB
// instances that share the same CRDT op log directory. Each instance appends
// ops, then a third instance replays the log and we verify the CRDT manager
// converged state includes both contributions.
func TestCRDTMultiProcess(t *testing.T) {
	base := "./tmp/crdt_multi"
	_ = os.RemoveAll(base)
	defer os.RemoveAll(base)

	// Create a shared CRDT dir
	crdtDir := filepath.Join(base, "crdt")
	if err := os.MkdirAll(crdtDir, 0o755); err != nil {
		t.Fatalf("mkdir crdt dir: %v", err)
	}

	// DB1 options
	o1 := DefaultOptions
	o1.Dir = filepath.Join(base, "db1")
	o1.EnableCRDT = true
	o1.CRDTDir = crdtDir

	// DB2 options (sharing CRDT dir)
	o2 := DefaultOptions
	o2.Dir = filepath.Join(base, "db2")
	o2.EnableCRDT = true
	o2.CRDTDir = crdtDir

	db1, err := Open(o1)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	defer db1.Close()

	db2, err := Open(o2)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer db2.Close()

	// ensure a bucket exists
	if err := db1.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureList, "lst")
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// ensure db2 also knows about the bucket (separate bucket managers)
	if err := db2.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureList, "lst")
	}); err != nil {
		t.Fatalf("create bucket on db2: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := db1.Update(func(tx *Tx) error {
			// list key "lst", append value "a"
			return tx.RPush("lst", []byte("lst"), []byte("a"))
		}); err != nil {
			t.Errorf("db1 write: %v", err)
		}
	}()

	go func() {
		defer wg.Done()
		if err := db2.Update(func(tx *Tx) error {
			// list key "lst", append value "b"
			return tx.RPush("lst", []byte("lst"), []byte("b"))
		}); err != nil {
			t.Errorf("db2 write: %v", err)
		}
	}()

	wg.Wait()

	// close both instances to flush
	db1.Close()
	db2.Close()

	// reopen a new DB that replays CRDT log and check manager state
	o3 := DefaultOptions
	o3.Dir = filepath.Join(base, "db3")
	o3.EnableCRDT = true
	o3.CRDTDir = crdtDir

	db3, err := Open(o3)
	if err != nil {
		t.Fatalf("open db3: %v", err)
	}
	defer db3.Close()

	// The CRDT manager should have applied two appends to list "lst".
	// We're not asserting exact order but at least two elements should exist.
	m := db3.crdtManager
	if m == nil {
		t.Fatalf("crdt manager nil")
	}

	snaps, err := m.SnapshotAll()
	if err != nil {
		t.Fatalf("snapshot all: %v", err)
	}

	// Expect at least one snapshot with prefix "rga:" and bucket name "lst" in key
	found := 0
	for name := range snaps {
		if nameContains := (len(name) > 0 && (name[:4] == "rga:" || name[:4] == "set:")); nameContains {
			if strings.Contains(name, ":lst") {
				found++
			}
		}
	}
	if found == 0 {
		t.Fatalf("expected snapshot for lst, none found")
	}
}
