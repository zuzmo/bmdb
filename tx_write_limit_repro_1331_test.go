package bmdb

import (
	"log"
	"os"
	"strconv"
	"testing"
)

// Reproduce the sequence up to the RPush at db_test.go:1331 and log diagnostics.
func TestRepro_SeqUpTo1331(t *testing.T) {
	opts := DefaultOptions
	limitCount := int64(10)
	opts.MaxWriteRecordCount = limitCount
	opts.SegmentSize = 8 * 1024
	// enable debug logging for detailed diagnostics
	opts.DebugLogs = true

	for _, idxMode := range []EntryIdxMode{HintKeyValAndRAMIdxMode, HintKeyAndRAMIdxMode} {
		opts.EntryIdxMode = idxMode
		tmpdir, _ := os.MkdirTemp("", "bmdb-repro-1331")
		opts.Dir = tmpdir
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		// cleanup
		func() {
			defer func() { db.Close(); os.RemoveAll(tmpdir) }()

			bucket1 := "bucket1"
			bucket2 := "bucket2"
			txCreateBucket(t, db, DataStructureList, bucket1, nil)
			txCreateBucket(t, db, DataStructureList, bucket2, nil)

			// Add limitCount records
			if err := db.Update(func(tx *Tx) error {
				for i := 0; i < int(limitCount); i++ {
					key := []byte("0")
					value := []byte(strconv.Itoa(i))
					if err := tx.LPush(bucket1, key, value); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("setup pushes failed: %v", err)
			}

			// follow the exact sequence from db_test.go up to line 1331
			txPush(t, db, bucket1, []byte("0"), []byte("value1"), false, nil, ErrTxnExceedWriteLimit)

			if err := db.Update(func(tx *Tx) error {
				return tx.LRem(bucket1, []byte("0"), 1, []byte("0"))
			}); err != nil {
				t.Fatalf("lrem failed: %v", err)
			}

			txPush(t, db, bucket1, []byte("0"), []byte("value1"), true, nil, nil)
			txPush(t, db, bucket1, []byte("0"), []byte("value1"), false, nil, ErrTxnExceedWriteLimit)

			if err := db.Update(func(tx *Tx) error {
				_, err := tx.LPop(bucket1, []byte("0"))
				return err
			}); err != nil {
				t.Fatalf("lpop failed: %v", err)
			}

			txPush(t, db, bucket1, []byte("0"), []byte("value1"), false, nil, nil)
			txPush(t, db, bucket1, []byte("0"), []byte("value1"), false, nil, ErrTxnExceedWriteLimit)

			if err := db.Update(func(tx *Tx) error {
				return tx.LTrim(bucket1, []byte("0"), 0, 0)
			}); err != nil {
				t.Fatalf("ltrim failed: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				for i := 0; i < int(limitCount)-2; i++ {
					key := []byte("0")
					value := []byte(strconv.Itoa(i))
					if err := tx.RPush(bucket1, key, value); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("rpush batch failed: %v", err)
			}

			txPush(t, db, bucket1, []byte("0"), []byte("value11"), false, nil, nil)
			txPush(t, db, bucket1, []byte("0"), []byte("value11"), false, nil, ErrTxnExceedWriteLimit)

			if err := db.Update(func(tx *Tx) error {
				return tx.LRemByIndex(bucket1, []byte("0"), 0, 1, 2)
			}); err != nil {
				t.Fatalf("lrembyindex failed: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				for i := 0; i < 2; i++ {
					key := []byte("0")
					value := []byte(strconv.Itoa(i))
					if err := tx.RPush(bucket1, key, value); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("rpush two failed: %v", err)
			}

			txPush(t, db, bucket2, []byte("0"), []byte("value11"), false, nil, nil)
			txPush(t, db, bucket1, []byte("0"), []byte("value11"), false, nil, ErrTxnExceedWriteLimit)

			// Delete bucket1
			txDeleteBucket(t, db, DataStructureList, bucket1, nil)

			// Add data to another bucket
			if err := db.Update(func(tx *Tx) error {
				for i := 0; i < int(limitCount)-1; i++ {
					key := []byte(strconv.Itoa(i))
					value := []byte(strconv.Itoa(i))
					if err := tx.RPush(bucket2, key, value); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("rpush to bucket2 failed: %v", err)
			}

			txPush(t, db, bucket2, []byte("key1"), []byte("value1"), false, nil, ErrTxnExceedWriteLimit)

			// Now re-run the sub-sequence that led to the failing RPush at 1331
			// This mirrors the test and logs diagnostics immediately before the
			// RPush expected to be rejected.
			if err := db.Update(func(tx *Tx) error {
				// allocator-only diagnostic
				curWriteCount, perBucket, _ := tx.getNewAddRecordCount()
				avail := int64(-1)
				if tx.db != nil && tx.db.slotAllocator != nil {
					avail = tx.db.slotAllocator.Available()
				}
				log.Printf("REPRO-1331: before RPush allocator_available=%d curWrite=%d pending=%d perBucket=%v",
					avail, curWriteCount, tx.pendingWrites.Size(), perBucket)
				return tx.RPush(bucket1, []byte("0"), []byte("value11"))
			}); err == nil {
				t.Fatalf("expected RPush at repro 1331 to be rejected but it succeeded")
			}
		}()
	}
}
