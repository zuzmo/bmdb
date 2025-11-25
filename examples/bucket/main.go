package main

import (
	"fmt"
	"log"

	"bmdb"
)

var (
	db *bmdb.DB
)

func init() {
	db, _ = bmdb.Open(
		bmdb.DefaultOptions,
		bmdb.WithDir("/tmp/bmdbexample/example_bucket"),
		// bmdb.WithRWMode(bmdb.MMap),
		// bmdb.WithSyncEnable(false),
	)
}

func main() {
	for i := 1; i <= 10; i++ {
		bucket := "bucket_" + fmt.Sprintf("%03d", i)

		if err := db.Update(
			func(tx *bmdb.Tx) error {
				return tx.NewBucket(bmdb.DataStructureBTree, bucket)
			}); err != nil {
			//log.Fatal(err)
		}

		if err := db.Update(
			func(tx *bmdb.Tx) error {
				key := []byte("name1")
				val := []byte("val1")
				return tx.Put(bucket, key, val, 0)
			}); err != nil {
			log.Fatal(err)
		}
	}

	fmt.Println("before iterate buckets")
	iterateBuckets()

	// delete bucket
	bucket := "bucket_003"
	if err := db.Update(
		func(tx *bmdb.Tx) error {
			return tx.DeleteBucket(bmdb.DataStructureBTree, bucket)
		}); err != nil {
		log.Fatal(err)
	}
	fmt.Println("after iterate buckets")
	iterateBuckets()
}

func iterateBuckets() {
	if err := db.View(
		func(tx *bmdb.Tx) error {
			return tx.IterateBuckets(bmdb.DataStructureBTree, "*", func(bucket string) bool {
				fmt.Println("bucket: ", bucket)
				return true
			})
		}); err != nil {
		log.Fatal(err)
	}
}
