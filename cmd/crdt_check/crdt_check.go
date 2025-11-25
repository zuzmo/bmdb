//go:build tools
// +build tools

package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	bmdb "bmdb"
)

func main() {
	var dbdir string
	var crdtdir string
	var expected int
	flag.StringVar(&dbdir, "dbdir", "./tmp/crdt_integ/db3", "DB dir to open for replay check")
	flag.StringVar(&crdtdir, "crdtdir", "./tmp/crdt_integ/crdt", "CRDT op log dir written by helpers")
	flag.IntVar(&expected, "expected", 0, "expected minimum number of RGA elements")
	verbose := flag.Bool("v", false, "verbose: list snapshot keys and sizes")
	flag.Parse()

	// ensure db dir exists
	if err := os.MkdirAll(dbdir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "mkdir dbdir: %v\n", err)
		os.Exit(3)
	}

	opt := bmdb.DefaultOptions
	opt.Dir = dbdir
	opt.EnableCRDT = true
	opt.CRDTDir = crdtdir

	db, err := bmdb.Open(opt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open replay db: %v\n", err)
		os.Exit(4)
	}
	defer db.Close()

	m := db.CrdtManager()
	if m == nil {
		fmt.Fprintf(os.Stderr, "crdt manager nil\n")
		os.Exit(5)
	}

	snaps, err := m.SnapshotAll()
	if err != nil {
		fmt.Fprintf(os.Stderr, "snapshot all: %v\n", err)
		os.Exit(6)
	}

	count := 0
	if *verbose {
		fmt.Printf("snapshot keys: %d\n", len(snaps))
	}
	for name, data := range snaps {
		if *verbose {
			fmt.Printf("snap %s len=%d\n", name, len(data))
		}
		if strings.HasPrefix(name, "rga:") && strings.Contains(name, "lst") {
			// crude parse to count non-empty values (same format as tests)
			off := 0
			if len(data) < 4 {
				if *verbose {
					fmt.Printf("  snap %s too small\n", name)
				}
				continue
			}
			if *verbose {
				// print first 32 bytes hex for inspection
				end := 32
				if end > len(data) {
					end = len(data)
				}
				fmt.Printf("  data[0:%d] = % x\n", end, data[:end])
			}
			// parse header N
			n := int(uint32(data[off])<<24 | uint32(data[off+1])<<16 | uint32(data[off+2])<<8 | uint32(data[off+3]))
			off += 4
			if *verbose {
				fmt.Printf("  parsed N=%d\n", n)
			}
			for i := 0; i < n; i++ {
				if off+2 > len(data) {
					break
				}
				idLen := int(uint16(data[off])<<8 | uint16(data[off+1]))
				off += 2
				if off+idLen > len(data) {
					break
				}
				id := string(data[off : off+idLen])
				off += idLen
				if off+4 > len(data) {
					break
				}
				valLen := int(uint32(data[off])<<24 | uint32(data[off+1])<<16 | uint32(data[off+2])<<8 | uint32(data[off+3]))
				off += 4
				if off+valLen > len(data) {
					break
				}
				val := data[off : off+valLen]
				if *verbose {
					fmt.Printf("    node %d id=%s valLen=%d valSample=%q\n", i, id, valLen, string(val))
				}
				if valLen > 0 {
					count++
				}
				off += valLen
			}
		}
	}

	fmt.Printf("found %d entries (expected >= %d)\n", count, expected)
	if count < expected {
		os.Exit(7)
	}
	os.Exit(0)
}
