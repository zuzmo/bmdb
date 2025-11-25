package main

import (
	"fmt"
	"log"

	"github.com/xujiajun/utils/strconv2"
	"github.com/xujiajun/utils/time2"
	"bmdb"
)

var (
	db     *bmdb.DB
	bucket string
)

func init() {
	time2.Start()
	db, _ = bmdb.Open(
		bmdb.DefaultOptions,
		bmdb.WithDir("/tmp/bmdbexample/example_batch"),
		// bmdb.WithRWMode(bmdb.MMap),
		// bmdb.WithSyncEnable(false),
	)
	bucket = "bucket1"
	fmt.Println("load cost:", time2.End())
}

func main() {
	time2.Start()

	if err := db.View(
		func(tx *bmdb.Tx) error {
			for i := 0; i < 10000; i++ {
				key := []byte("namename" + strconv2.IntToStr(i))
				if _, err := tx.Get(bucket, key); err != nil {
					log.Println("key", string(key))
					return err
				}
			}
			return nil
		}); err != nil {
		log.Fatal(err)
	}

	fmt.Println("read cost", time2.End())
}
