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
	db, _ = bmdb.Open(
		bmdb.DefaultOptions,
		bmdb.WithDir("/tmp/bmdbexample/example_batch"),
		// bmdb.WithRWMode(bmdb.MMap),
		// bmdb.WithSyncEnable(false),
	)
}

func createBucket() {
	if err := db.Update(
		func(tx *bmdb.Tx) error {
			return tx.NewBucket(bmdb.DataStructureBTree, "bucket1")
		}); err != nil {
		//log.Fatal(err)
	}
}

func main() {
	time2.Start()

	bucket = "bucket1"
	// create bucket first
	createBucket()
	end := 1

	for j := 1; j <= end; j++ {
		if err := db.Update(
			func(tx *bmdb.Tx) error {
				for i := (j - 1) * 10000; i < j*10000; i++ {
					key := []byte("namename" + strconv2.IntToStr(i))
					val := []byte("valvalvavalvalvalvavalvalvalvavalvalvalvaval" + strconv2.IntToStr(i))
					if err := tx.Put(bucket, key, val, 0); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
			log.Fatal(err)
		}
	}

	fmt.Println("batch put data cost: ", time2.End())

	time2.Start()
	wb, err := db.NewWriteBatch()
	if err != nil {
		fmt.Println("NewWriteBatch() fail, err=", err)
	}
	N := 10000
	for i := 0; i < N; i++ {
		key := []byte("namename" + strconv2.IntToStr(i))
		val := []byte("valvalvavalvalvalvavalvalvalvavalvalvalvaval" + strconv2.IntToStr(i))
		if err := wb.Put(bucket, key, val, 0); err != nil {
			fmt.Println("batch write entry fail, err=", err)
			log.Fatal(err)
		}
	}
	if err := wb.Flush(); err != nil {
		fmt.Println("batch write flush fail, err=", err)
	}
	fmt.Printf("Time taken via batch write: %v\n", time2.End())

	time2.Start()
	if err := wb.Reset(); err != nil {
		fmt.Println("batch write Reset fail, err=", err)
	}
	for i := 0; i < N; i++ {
		key := []byte("namename" + strconv2.IntToStr(i))
		if err := wb.Delete(bucket, key); err != nil {
			fmt.Println("batch delete entry fail, err=", err)
			log.Fatal(err)
		}
	}
	if err := wb.Flush(); err != nil {
		fmt.Println("batch delete flush fail, err=", err)
	}
	fmt.Printf("Time taken via batch delete: %v\n", time2.End())
}
