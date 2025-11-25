package fulltext

import (
	"sync"
	"testing"

	bmdb "bmdb"
)

func TestAtomicFulltextBasic(t *testing.T) {
	a := bmdb.NewAtomicFulltext(nil)
	a.Add("hello", 1)
	a.Add("hello", 2)

	bm := a.GetPosting("hello")
	if bm == nil || bm.GetCardinality() != 2 {
		t.Fatalf("expected posting cardinality 2, got %v", bm)
	}

	res := a.SearchAnd([]string{"hello"})
	if res.GetCardinality() != 2 {
		t.Fatalf("expected search result cardinality 2, got %d", res.GetCardinality())
	}

	a.Remove("hello", 1)
	bm2 := a.GetPosting("hello")
	if bm2 == nil || bm2.GetCardinality() != 1 {
		t.Fatalf("expected posting cardinality 1 after remove, got %v", bm2)
	}
}

func TestAtomicFulltextConcurrent(t *testing.T) {
	a := bmdb.NewAtomicFulltext(nil)
	var wg sync.WaitGroup
	writers := 10
	perWriter := 100
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func(id uint32) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				a.Add("k", id*100+uint32(j))
			}
		}(uint32(i))
	}

	// readers concurrently call SearchAnd
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		for i := 0; i < 50; i++ {
			_ = a.SearchAnd([]string{"k"})
		}
	}()

	wg.Wait()
	rwg.Wait()

	bm := a.GetPosting("k")
	if bm == nil || bm.GetCardinality() != uint64(writers*perWriter) {
		t.Fatalf("expected %d postings, got %d", writers*perWriter, bm.GetCardinality())
	}
}
