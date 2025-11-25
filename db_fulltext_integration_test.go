package bmdb

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDB_FulltextIntegration(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "bmdb-ft-test")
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
	// create bucket first
	txCreateBucket(t, db, DataStructureBTree, "bucket", nil)

	if err := db.Update(func(tx *Tx) error {
		return tx.Put("bucket", []byte("k1"), []byte("hello world"), 0)
	}); err != nil {
		t.Fatalf("put: %v", err)
	}

	// Find bucket id
	b, err := db.bm.GetBucket(DataStructureBTree, BucketName("bucket"))
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}
	bid := b.Id
	ft := db.Index.getFulltext(bid)
	res := ft.SearchAnd([]string{"hello"})
	if res.GetCardinality() == 0 {
		t.Fatalf("expected search hits for 'hello'")
	}

	// Delete and ensure removed
	if err := db.Update(func(tx *Tx) error {
		return tx.Delete("bucket", []byte("k1"))
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}

	res2 := ft.SearchAnd([]string{"hello"})
	if res2.GetCardinality() != 0 {
		t.Fatalf("expected no hits after delete")
	}
}
