//go:build tools
// +build tools

package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"bmdb"
)

func main() {
	var base string
	var crdtdir string
	flag.StringVar(&base, "base", "./tmp/crdt_helper_local", "base working dir")
	flag.StringVar(&crdtdir, "crdt", "", "crdt dir (overrides base/crdt)")
	flag.Parse()

	if crdtdir == "" {
		crdtdir = filepath.Join(base, "crdt")
	}
	_ = os.MkdirAll(base, 0o755)
	_ = os.MkdirAll(crdtdir, 0o755)

	opt := bmdb.DefaultOptions
	opt.Dir = filepath.Join(base, "db")
	opt.EnableCRDT = true
	opt.CRDTDir = crdtdir
	// batch appends, sync once at the end
	opt.CRDTSyncOnAppend = false
	opt.CRDTDebugLogs = true

	db, err := bmdb.Open(opt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open db: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	if err := db.Update(func(tx *bmdb.Tx) error {
		return tx.NewBucket(bmdb.DataStructureList, "lst")
	}); err != nil {
		fmt.Fprintf(os.Stderr, "new bucket: %v\n", err)
		os.Exit(2)
	}

	for i := 0; i < 5; i++ {
		if err := db.Update(func(tx *bmdb.Tx) error {
			return tx.RPush("lst", []byte("lst"), []byte("v"+strconv.Itoa(i)))
		}); err != nil {
			fmt.Fprintf(os.Stderr, "rpush: %v\n", err)
			os.Exit(3)
		}
	}
	// ensure the op log is fsynced once before exit to make writes durable
	if db.CrdtManager() != nil { /* noop: just reference */
	}
	if db != nil && db.CrdtManager() != nil {
		if l := db.CrdtManager(); l == nil {
			// nothing
		}
	}
	if db != nil {
		if db.CrdtManager() != nil {
			// prefer db.crdtLog.Sync via reflection-like access: open the log file path and fsync
		}
	}
	// use DB Close which attempts a Sync in release path
	db.Close()
	fmt.Println("done")
}
