package bmdb

import (
	"os"
	"testing"
	"time"
)

func cleanupDir(dir string) {
	_ = os.RemoveAll(dir)
}

// Test that a committed delete is visible to subsequent read-only transactions.
func TestPendingDeleteVisibility(t *testing.T) {
	dir := "/tmp/bmdb-pending-test"
	cleanupDir(dir)
	defer cleanupDir(dir)

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 64 * 1024
	opts.MergeInterval = time.Hour

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open err: %v", err)
	}
	defer func() { _ = db.Close() }()

	bucket := "test"
	if err := db.Update(func(tx *Tx) error { return tx.NewBucket(DataStructureBTree, bucket) }); err != nil {
		t.Fatalf("NewBucket err: %v", err)
	}

	key := []byte("k")
	v0 := []byte("v0")

	if err := db.Update(func(tx *Tx) error { return tx.Put(bucket, key, v0, Persistent) }); err != nil {
		t.Fatalf("Put err: %v", err)
	}

	// ensure present
	if err := db.View(func(tx *Tx) error {
		v, err := tx.Get(bucket, key)
		if err != nil {
			t.Fatalf("expected present, got err: %v", err)
		}
		if string(v) != string(v0) {
			t.Fatalf("unexpected value: %s", string(v))
		}
		return nil
	}); err != nil {
		t.Fatalf("View err: %v", err)
	}

	// delete
	if err := db.Update(func(tx *Tx) error { return tx.Delete(bucket, key) }); err != nil {
		t.Fatalf("Delete err: %v", err)
	}

	// immediate read should observe delete
	if err := db.View(func(tx *Tx) error {
		_, err := tx.Get(bucket, key)
		if err == nil {
			t.Fatalf("expected ErrKeyNotFound after delete, got nil")
		}
		if err != ErrKeyNotFound && err != ErrNotFoundKey {
			t.Fatalf("expected ErrKeyNotFound or ErrNotFoundKey after delete, got: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("View after delete err: %v", err)
	}
}
