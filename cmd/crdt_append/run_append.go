//go:build tools
// +build tools

package main

import (
	"fmt"
	"os"
	"path/filepath"

	"bmdb/crdt"
)

func main() {
	dir := "./tmp/crdt_append"
	_ = os.RemoveAll(dir)
	_ = os.MkdirAll(dir, 0o755)
	l, err := crdt.OpenLog(dir, "op.log")
	if err != nil {
		fmt.Fprintf(os.Stderr, "openlog: %v\n", err)
		os.Exit(1)
	}
	defer l.Close()
	op := crdt.Op{Type: "list:append", Key: "B1|3|lst:lst", Value: []byte("v"), Actor: "1", Seq: 1}
	off, err := l.Append(op)
	if err != nil {
		fmt.Fprintf(os.Stderr, "append err: %v\n", err)
		os.Exit(2)
	}
	fmt.Printf("wrote off=%d\n", off)
	fi, _ := os.Stat(filepath.Join(dir, "op.log"))
	fmt.Printf("size=%d\n", fi.Size())
}
