//go:build tools
// +build tools

package main

import (
	"fmt"
	"os"
	"path/filepath"

	"bmdb"
	"bmdb/crdt"
)

func main() {
	base := "./tmp/crdt_dbg"
	_ = os.RemoveAll(base)
	// do not defer remove
	crdtDir := filepath.Join(base, "crdt")
	_ = os.MkdirAll(crdtDir, 0o755)

	// db1
	o1 := bmdb.DefaultOptions
	o1.Dir = filepath.Join(base, "db1")
	o1.EnableCRDT = true
	o1.CRDTDir = crdtDir
	db1, err := bmdb.Open(o1)
	if err != nil {
		panic(err)
	}
	defer db1.Close()
	// create bucket
	if err := db1.Update(func(tx *bmdb.Tx) error {
		return tx.NewBucket(bmdb.DataStructureList, "lst")
	}); err != nil {
		panic(err)
	}
	// write a value
	if err := db1.Update(func(tx *bmdb.Tx) error {
		return tx.RPush("lst", []byte("lst"), []byte("a"))
	}); err != nil {
		panic(err)
	}
	db1.Close()

	// db2
	o2 := bmdb.DefaultOptions
	o2.Dir = filepath.Join(base, "db2")
	o2.EnableCRDT = true
	o2.CRDTDir = crdtDir
	db2, err := bmdb.Open(o2)
	if err != nil {
		panic(err)
	}
	// create bucket on db2
	if err := db2.Update(func(tx *bmdb.Tx) error {
		return tx.NewBucket(bmdb.DataStructureList, "lst")
	}); err != nil {
		panic(err)
	}
	if err := db2.Update(func(tx *bmdb.Tx) error {
		return tx.RPush("lst", []byte("lst"), []byte("b"))
	}); err != nil {
		panic(err)
	}
	db2.Close()

	// db3 replay
	o3 := bmdb.DefaultOptions
	o3.Dir = filepath.Join(base, "db3")
	o3.EnableCRDT = true
	o3.CRDTDir = crdtDir
	db3, err := bmdb.Open(o3)
	if err != nil {
		panic(err)
	}
	defer db3.Close()

	m := db3.CrdtManager()
	if m == nil {
		fmt.Println("crdt manager nil")
		return
	}
	snaps, err := m.SnapshotAll()
	if err != nil {
		panic(err)
	}
	fmt.Printf("snapshots found: %d\n", len(snaps))
	for k := range snaps {
		fmt.Printf("snapshot key=%q\n", k)
	}
	// print op.log size
	fi, err := os.Stat(filepath.Join(crdtDir, "op.log"))
	if err == nil {
		fmt.Printf("op.log size=%d\n", fi.Size())
	}

	// Replay raw op.log to inspect op keys bytes
	if l, err := crdt.OpenLog(crdtDir, "op.log"); err == nil {
		fmt.Println("--- raw op.log replay ---")
		_ = l.Replay(func(op crdt.Op) error {
			fmt.Printf("op type=%q key=%q bytes=%#v\n", op.Type, op.Key, []byte(op.Key))
			return nil
		})
		fmt.Println("--- end replay ---")
	}
	// Note: cannot access unexported BucketManager from outside package. If
	// you need to inspect bucket ids, run equivalent checks inside the repo
	// or add a temporary exported accessor for debugging.
}
