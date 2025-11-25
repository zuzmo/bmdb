package bmdb

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDB_FulltextOptionDisabled(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "bmdb-ft-opt-test")
	_ = os.RemoveAll(dir)
	opts := DefaultOptions
	opts.Dir = dir
	opts.EntryIdxMode = HintKeyValAndRAMIdxMode
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(dir)
	}()

	// create bucket with fulltext disabled
	err = db.Update(func(tx *Tx) error {
		return tx.NewBucketWithFulltext(DataStructureBTree, "b_noft", false)
	})
	if err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// put a value
	err = db.Update(func(tx *Tx) error {
		return tx.Put("b_noft", []byte("k"), []byte("alpha beta"), 0)
	})
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	// search should return ErrNoFulltextIndex
	_, err = db.SearchFulltext("b_noft", []string{"alpha"})
	if err == nil {
		t.Fatalf("expected ErrNoFulltextIndex")
	}
	if err != ErrNoFulltextIndex {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestDB_FulltextOptionEnabled(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "bmdb-ft-opt-test2")
	_ = os.RemoveAll(dir)
	opts := DefaultOptions
	opts.Dir = dir
	opts.EntryIdxMode = HintKeyValAndRAMIdxMode
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(dir)
	}()

	// create bucket with fulltext enabled
	err = db.Update(func(tx *Tx) error {
		return tx.NewBucketWithFulltext(DataStructureBTree, "b_ft", true)
	})
	if err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// put a value
	err = db.Update(func(tx *Tx) error {
		return tx.Put("b_ft", []byte("k"), []byte("gamma delta"), 0)
	})
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	bm, err := db.SearchFulltext("b_ft", []string{"gamma"})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if bm.GetCardinality() == 0 {
		t.Fatalf("expected hits for gamma")
	}
}
