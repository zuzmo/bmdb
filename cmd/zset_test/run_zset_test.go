//go:build tools
// +build tools

package main

import (
	"fmt"
	"os"
	"path/filepath"

	"bmdb"
)

func main() {
	base := "./tmp/zset_run"
	_ = os.RemoveAll(base)
	_ = os.MkdirAll(base, 0o755)
	opt := bmdb.DefaultOptions
	opt.Dir = filepath.Join(base, "db")
	db, err := bmdb.Open(opt)
	if err != nil {
		panic(err)
	}
	defer func() {
		db.Close()
	}()
	bucket := "bucket"
	// create bucket
	err = db.Update(func(tx *bmdb.Tx) error {
		return tx.NewBucket(bmdb.DataStructureSortedSet, bucket)
	})
	if err != nil {
		panic(err)
	}
	for i := 0; i < 10; i++ {
		if err := db.Update(func(tx *bmdb.Tx) error {
			return tx.ZAdd(bucket, []byte("k"), float64(i), []byte(fmt.Sprintf("v%d", i)))
		}); err != nil {
			panic(err)
		}
	}
	// now read card
	card, err := func() (int, error) {
		var c int
		err := db.View(func(tx *bmdb.Tx) error {
			ci, err := tx.ZCard(bucket, []byte("k"))
			if err != nil {
				return err
			}
			c = ci
			return nil
		})
		return c, err
	}()
	fmt.Printf("ZCard=%d err=%v\n", card, err)
}
