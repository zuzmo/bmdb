package bmdb

import (
	"fmt"
	"strconv"
	"testing"
)

func runCase(t *testing.T, caseName string, initial int, pushes int, maxWrite int) {
	opts := DefaultOptions
	opts.Dir = "/tmp/bmdb-repro-cases"
	opts.MaxWriteRecordCount = int64(maxWrite)
	opts.EntryIdxMode = HintKeyAndRAMIdxMode
	opts.DebugLogs = true

	runBMDBTest(t, &opts, func(t *testing.T, db *DB) {
		bucket := "b"
		txCreateBucket(t, db, DataStructureList, bucket, nil)
		// setup initial elements
		if initial > 0 {
			err := db.Update(func(tx *Tx) error {
				for i := 0; i < initial; i++ {
					if err := tx.RPush(bucket, []byte("0"), []byte(strconv.Itoa(i))); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("setup RPush err: %v", err)
			}
		}

		// then attempt pushes in single transaction
		err := db.Update(func(tx *Tx) error {
			for i := 0; i < pushes; i++ {
				if err := tx.RPush(bucket, []byte("0"), []byte(fmt.Sprintf("p%d", i))); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Logf("Case %s: Update returned error: %v", caseName, err)
		} else {
			t.Logf("Case %s: Update succeeded", caseName)
		}
	})
}

func TestThreeCases(t *testing.T) {
	runCase(t, "1item_limit1", 1, 1, 1)
	runCase(t, "1item_limit2", 1, 1, 2)
	runCase(t, "2items_limit1", 2, 2, 1)
}
