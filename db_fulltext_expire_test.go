package bmdb

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDB_FulltextExpireIntegration(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "bmdb-ft-expire-test")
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

	txCreateBucket(t, db, DataStructureBTree, "bucket", nil)

	// Put with TTL=1 second
	if err := db.Update(func(tx *Tx) error {
		return tx.Put("bucket", []byte("k1"), []byte("hello ttl"), 1)
	}); err != nil {
		t.Fatalf("put: %v", err)
	}

	b, err := db.bm.GetBucket(DataStructureBTree, BucketName("bucket"))
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}
	bid := b.Id
	ft := db.Index.getFulltext(bid)

	res := ft.SearchAnd([]string{"hello"})
	if res.GetCardinality() == 0 {
		t.Fatalf("expected search hits for 'hello' before expiry")
	}

	// wait for expiry and let expire callback run (polling)
	waitFor(t, func() bool {
		db.checkListExpired()
		res2 := ft.SearchAnd([]string{"hello"})
		return res2.GetCardinality() == 0
	}, 2*time.Second)
	// final assertion is performed by waitFor above
}
