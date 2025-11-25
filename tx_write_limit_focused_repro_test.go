package bmdb

import (
	"log"
	"os"
	"strconv"
	"testing"
)

// Focused reproducer for the precise failing step in TestDB_DataStructureListWriteRecordLimit.
// This runs the sequence up to the call at db_test.go:1331 and logs authoritative and
// simulated values immediately before performing the RPush that the suite expects to
// be rejected.
func TestFocusedRepro_Step1331(t *testing.T) {
	opts := DefaultOptions
	opts.MaxWriteRecordCount = 10
	tmpdir, _ := os.MkdirTemp("", "bmdb-repro-focused")
	opts.Dir = tmpdir
	opts.SegmentSize = 8 * 1024
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { db.Close(); os.RemoveAll(tmpdir) }()

	bucket1 := "bucket1"
	bucket2 := "bucket2"
	txCreateBucket(t, db, DataStructureList, bucket1, nil)
	txCreateBucket(t, db, DataStructureList, bucket2, nil)

	// Add initial limitCount items via LPush
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			if err := tx.LPush(bucket1, []byte("0"), []byte(strconv.Itoa(i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("setup pushes: %v", err)
	}

	// Now perform the LRem (remove 1 value), then LPush, then RPush that at line 1331
	// Sequence adapted from db_test.go
	if err := db.Update(func(tx *Tx) error {
		if err := tx.LRem(bucket1, []byte("0"), 1, []byte("0")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("lrem failed: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		if err := tx.LPush(bucket1, []byte("0"), []byte("value1")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("lpush failed: %v", err)
	}

	// This is the step that the test expects to be rejected (line ~1331)
	err = db.Update(func(tx *Tx) error {
		// collect diagnostics right before the operation using allocator metrics
		curWriteCount, perBucket, cerr := tx.getNewAddRecordCount()
		if cerr != nil {
			return cerr
		}
		avail := int64(-1)
		if tx.db != nil && tx.db.slotAllocator != nil {
			avail = tx.db.slotAllocator.Available()
		}
		log.Printf("FOCUSED-STEP: before RPush allocator_available=%d curWrite=%d pending=%d perBucket=%v",
			avail, curWriteCount, tx.pendingWrites.Size(), perBucket)

		// also compute positive-add and max-intermediate for visibility
		if pos, _ := tx.getPositiveAddRecordCount(); true {
			log.Printf("FOCUSED-STEP: positiveAdd=%d", pos)
		}
		if maxInt, _ := tx.getMaxIntermediaryAddCount(); true {
			log.Printf("FOCUSED-STEP: maxIntermediaryAdd=%d", maxInt)
		}

		// perform the op we expect to be rejected
		if err := tx.RPush(bucket1, []byte("0"), []byte("value11")); err != nil {
			return err
		}
		return nil
	})

	log.Printf("FOCUSED-STEP: RPush returned err=%v", err)

	if err == nil {
		t.Fatalf("expected RPush to be rejected (ErrTxnExceedWriteRecordLimit) but got nil")
	}
}
