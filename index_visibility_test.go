package bmdb

import (
	"os"
	"testing"
)

// TestIndexVisibility performs a minimal Put -> Commit -> Get to reproduce
// an index visibility problem introduced during concurrent/CRDT work.
func TestIndexVisibility(t *testing.T) {
	dir := "./tmp/index_vis_test"
	_ = os.RemoveAll(dir)
	defer os.RemoveAll(dir)

	o := DefaultOptions
	o.Dir = dir
	db, err := Open(o)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	bucket := "test"
	key := []byte("k1")
	val := []byte("v1")

	// create bucket in its own transaction and commit so BucketManager has it
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}

	if err := tx.NewBucket(DataStructureBTree, bucket); err != nil {
		tx.Rollback()
		t.Fatalf("new bucket: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit new bucket: %v", err)
	}

	// now perform put in a new writable transaction
	tx2, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}

	if err := tx2.Put(bucket, key, val, 0); err != nil {
		tx2.Rollback()
		t.Fatalf("put: %v", err)
	}

	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit put: %v", err)
	}
	tx3, err := db.Begin(false)
	if err != nil {
		t.Fatalf("begin read tx: %v", err)
	}
	v, err := tx3.Get(bucket, key)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(v) != string(val) {
		t.Fatalf("value mismatch: got %q want %q", v, val)
	}

	tx3.Rollback()
}
