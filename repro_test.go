package bmdb

import (
	"fmt"
	"os"
	"testing"
	"time"
)

func cleanup(dir string) {
	_ = os.RemoveAll(dir)
}

func TestReproPutDelete(t *testing.T) {
	dir := "/tmp/bmdb-repro"
	cleanup(dir)
	defer cleanup(dir)

	opts := DefaultOptions
	opts.Dir = dir
	// make operations fast for repro
	opts.SegmentSize = 64 * 1024
	opts.MergeInterval = time.Hour

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open err: %v", err)
	}
	defer func() { _ = db.Close() }()

	bucket := "repro"
	// create bucket
	err = db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	})
	if err != nil {
		t.Fatalf("NewBucket err: %v", err)
	}

	key := []byte("k1")
	val0 := []byte("v0")
	val1 := []byte("v1")

	// put v0
	err = db.Update(func(tx *Tx) error {
		return tx.Put(bucket, key, val0, Persistent)
	})
	if err != nil {
		t.Fatalf("Put v0 err: %v", err)
	}

	// read back
	err = db.View(func(tx *Tx) error {
		v, err := tx.Get(bucket, key)
		fmt.Printf("After put: err=%v value=%s\n", err, string(v))
		return nil
	})
	if err != nil {
		t.Fatalf("View after put err: %v", err)
	}

	// update to v1
	err = db.Update(func(tx *Tx) error {
		return tx.Put(bucket, key, val1, Persistent)
	})
	if err != nil {
		t.Fatalf("Put v1 err: %v", err)
	}

	// read back v1
	err = db.View(func(tx *Tx) error {
		v, err := tx.Get(bucket, key)
		fmt.Printf("After update: err=%v value=%s\n", err, string(v))
		return nil
	})
	if err != nil {
		t.Fatalf("View after update err: %v", err)
	}

	// delete
	err = db.Update(func(tx *Tx) error {
		return tx.Delete(bucket, key)
	})
	if err != nil {
		t.Fatalf("Delete err: %v", err)
	}

	// immediate read after delete
	err = db.View(func(tx *Tx) error {
		v, err := tx.Get(bucket, key)
		fmt.Printf("After delete (immediate): err=%v value=%s\n", err, string(v))
		return nil
	})
	if err != nil {
		t.Fatalf("View after delete err: %v", err)
	}

	// give some time for background processing (expiry/merge) — short sleep
	time.Sleep(200 * time.Millisecond)

	// read again
	err = db.View(func(tx *Tx) error {
		v, err := tx.Get(bucket, key)
		fmt.Printf("After delete (later): err=%v value=%s\n", err, string(v))
		return nil
	})
	if err != nil {
		t.Fatalf("View after delete later err: %v", err)
	}
}
