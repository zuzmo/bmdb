package bmdb

import (
	"log"
	"os"
	"strconv"
	"testing"
)

// Reproducer test: run the same sequence used in TestDB_DataStructureListWriteRecordLimit
// but log authoritative count and simulated curWriteCount at each decision point so we
// can inspect where enforcement differs from the test expectations.
func TestRepro_ListWriteLimitSequence(t *testing.T) {
	opts := DefaultOptions
	opts.MaxWriteRecordCount = 10
	tmpdir, _ := os.MkdirTemp("", "bmdb-repro")
	opts.Dir = tmpdir
	opts.SegmentSize = 8 * 1024
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		db.Close()
		os.RemoveAll(tmpdir)
	}()

	bucket1 := "bucket1"
	bucket2 := "bucket2"
	txCreateBucket(t, db, DataStructureList, bucket1, nil)
	txCreateBucket(t, db, DataStructureList, bucket2, nil)

	// Add limitCount records
	err = db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			key := []byte("0")
			value := []byte(strconv.Itoa(i))
			err = tx.LPush(bucket1, key, value)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("setup pushes: %v", err)
	}

	// Now reproduce the interactions and log diagnostics around each push
	steps := []struct {
		desc string
		op   func() error
	}{
		{"Trigger push expecting exceed", func() error {
			return db.Update(func(tx *Tx) error {
				count, _, _ := tx.getNewAddRecordCount()
				// allocator-only diagnostics
				avail := int64(-1)
				if tx.db != nil && tx.db.slotAllocator != nil {
					avail = tx.db.slotAllocator.Available()
				}
				log.Printf("STEP: before trigger allocator_available=%d curWrite=%d pending=%d", avail, count, tx.pendingWrites.Size())
				// perform RPush
				err := tx.RPush(bucket1, []byte("0"), []byte("value1"))
				return err
			})
		}},
	}

	for i, s := range steps {
		err := s.op()
		log.Printf("Step %d (%s) returned err=%v", i, s.desc, err)
	}
}
