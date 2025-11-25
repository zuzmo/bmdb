package bmdb

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDB_FulltextBucketIsolation(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "bmdb-ft-isolation-test")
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

	// create two buckets
	txCreateBucket(t, db, DataStructureBTree, "bucket1", nil)
	txCreateBucket(t, db, DataStructureBTree, "bucket2", nil)

	if err := db.Update(func(tx *Tx) error {
		// use distinct tokens to verify bucket-level isolation
		if err := tx.Put("bucket1", []byte("k1"), []byte("alpha"), 0); err != nil {
			return err
		}
		if err := tx.Put("bucket2", []byte("k2"), []byte("beta"), 0); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("put: %v", err)
	}

	b1, err := db.bm.GetBucket(DataStructureBTree, BucketName("bucket1"))
	if err != nil {
		t.Fatalf("get bucket1: %v", err)
	}
	b2, err := db.bm.GetBucket(DataStructureBTree, BucketName("bucket2"))
	if err != nil {
		t.Fatalf("get bucket2: %v", err)
	}

	ft1 := db.Index.getFulltext(b1.Id)
	ft2 := db.Index.getFulltext(b2.Id)

	res1 := ft1.SearchAnd([]string{"alpha"})
	if res1.GetCardinality() == 0 {
		t.Fatalf("expected search hits in bucket1 for 'alpha'")
	}
	res2 := ft2.SearchAnd([]string{"alpha"})
	if res2.GetCardinality() != 0 {
		t.Fatalf("expected no hits in bucket2 for 'alpha'")
	}

	// vice versa
	res21 := ft2.SearchAnd([]string{"beta"})
	if res21.GetCardinality() == 0 {
		t.Fatalf("expected search hits in bucket2 for 'beta'")
	}
	res12 := ft1.SearchAnd([]string{"beta"})
	if res12.GetCardinality() != 0 {
		t.Fatalf("expected no hits in bucket1 for 'beta'")
	}
}
