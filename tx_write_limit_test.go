package bmdb

import (
	"os"
	"strconv"
	"testing"
)

// This test file contains small unit tests targeting the write-limit helpers
// so we can reproduce and fix net-change computation issues deterministically.

func setupTestDB(t *testing.T) *DB {
	tmpdir, err := os.MkdirTemp("", "bmdb-wltest")
	if err != nil {
		t.Fatalf("mktemp: %v", err)
	}
	opt := DefaultOptions
	opt.Dir = tmpdir
	opt.SegmentSize = 8 * 1024
	db, err := Open(opt)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	return db
}

func teardownTestDB(t *testing.T, db *DB) {
	d := db.opt.Dir
	db.Close()
	os.RemoveAll(d)
}

func TestSimulateListNetChange_SimplePushes(t *testing.T) {
	db := setupTestDB(t)
	defer teardownTestDB(t, db)

	bucket := "bucket1"
	// Create the bucket using the test helper
	txCreateBucket(t, db, DataStructureList, bucket, nil)

	// Add some initial items directly via Update
	err := db.Update(func(tx *Tx) error {
		for i := 0; i < 5; i++ {
			if err := tx.LPush(bucket, []byte("0"), []byte(strconv.Itoa(i))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("setup LPush: %v", err)
	}

	// Create a transaction with multiple pushes that should net-add 3
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	for i := 0; i < 3; i++ {
		tx.LPush(bucket, []byte("0"), []byte("x"))
	}

	// call helper
	count, _, err := tx.getNewAddRecordCount()
	if err != nil {
		t.Fatalf("getNewAddRecordCount: %v", err)
	}
	if count != 3 {
		t.Fatalf("expected net-add 3, got %d", count)
	}
}
