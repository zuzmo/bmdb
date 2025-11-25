package main

import (
	"log"

	"bmdb"
)

// Currently, bmdb will persist empty bucket.
// So there will no bucket not found when rerun
// this binary.

func main() {
	db, err := bmdb.Open(
		bmdb.DefaultOptions,
		bmdb.WithDir("./bmdb"),
	)

	if err != nil {
		log.Fatalln("Open bmdb :", err)
	}
	defer db.Close()
	bucket := "test_bucket"
	ds := bmdb.DataStructureBTree
	key := "key"

	if err := db.Update(func(tx *bmdb.Tx) error {
		if !tx.ExistBucket(ds, bucket) {
			err = tx.NewBucket(ds, bucket)
			if err != nil {
				return err
			}
			log.Printf("success init bucket %s", bucket)
			return nil
		}
		return nil
	}); err != nil {
		log.Fatalln("NewBucket error:", err)
	}

	if err := db.View(func(tx *bmdb.Tx) error {
		_, err := tx.Get(bucket, []byte(key))
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		// always key not found
		log.Println("get error:", err)
	}
}
