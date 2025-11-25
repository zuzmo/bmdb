package bmdb

import (
	"log"
	"strconv"
	"testing"
)

func TestReproListLengthOne(t *testing.T) {
	opts := DefaultOptions
	opts.Dir = "/tmp/bmdb-repro"
	opts.MaxWriteRecordCount = 2
	opts.EntryIdxMode = HintKeyAndRAMIdxMode
	// Enable debug logs to capture our instrumentation
	opts.DebugLogs = true
	runBMDBTest(t, &opts, func(t *testing.T, db *DB) {
		bucket1 := "bucket1"
		txCreateBucket(t, db, DataStructureList, bucket1, nil)
		// Start with a single element list
		err := db.Update(func(tx *Tx) error {
			return tx.LPush(bucket1, []byte("0"), []byte("v0"))
		})
		if err != nil {
			log.Printf("setup LPush err: %v", err)
			t.Fatal(err)
		}
		// Attempt to push one more -> should be allowed or rejected depending on logic
		txPush(t, db, bucket1, []byte("0"), []byte("value1"), false, nil, nil)
		// Do an LRem to remove one
		err = db.Update(func(tx *Tx) error {
			return tx.LRem(bucket1, []byte("0"), 1, []byte("v0"))
		})
		if err != nil {
			log.Printf("LRem err: %v", err)
			t.Fatal(err)
		}
		// Push again and check behavior
		txPush(t, db, bucket1, []byte("0"), []byte("value1"), true, nil, nil)
		// Pop and push sequence
		err = db.Update(func(tx *Tx) error {
			_, err := tx.LPop(bucket1, []byte("0"))
			return err
		})
		if err != nil {
			log.Printf("LPop err: %v", err)
			t.Fatal(err)
		}
		// LTrim to empty then RPush to refill and test boundary
		err = db.Update(func(tx *Tx) error {
			return tx.LTrim(bucket1, []byte("0"), 0, 0)
		})
		if err != nil {
			log.Printf("LTrim err: %v", err)
			t.Fatal(err)
		}
		// Now push a couple items
		err = db.Update(func(tx *Tx) error {
			for i := 0; i < 2; i++ {
				if err := tx.RPush(bucket1, []byte("0"), []byte(strconv.Itoa(i))); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			log.Printf("RPush err: %v", err)
			t.Fatal(err)
		}
		// Final push that might exceed limit
		txPush(t, db, bucket1, []byte("0"), []byte("final"), false, nil, nil)
	})
}
