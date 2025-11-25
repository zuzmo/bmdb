package fulltext

import (
	"sync"
	"testing"

	bmdb "bmdb"
)

func TestAtomicFulltext_AddRemoveGetSearch(t *testing.T) {
	a := bmdb.NewAtomicFulltext(nil)
	a.Add("a", 1)
	a.Add("a", 2)
	a.Add("b", 2)

	bm := a.GetPosting("a")
	if bm == nil || bm.GetCardinality() != 2 {
		t.Fatalf("expected 2 postings for 'a', got %v", bm)
	}

	res := a.SearchAnd([]string{"a", "b"})
	if res.GetCardinality() != 1 {
		t.Fatalf("expected intersection cardinality 1, got %d", res.GetCardinality())
	}

	a.Remove("a", 1)
	bm2 := a.GetPosting("a")
	if bm2 == nil || bm2.GetCardinality() != 1 {
		t.Fatalf("expected 1 posting for 'a' after remove, got %v", bm2)
	}
}

func TestAtomicFulltext_ConcurrentReadersWriters(t *testing.T) {
	a := bmdb.NewAtomicFulltext(nil)
	var wg sync.WaitGroup
	writers := 20
	perWriter := 200
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		go func(id uint32) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				a.Add("k", id*1000+uint32(j))
			}
		}(uint32(i))
	}

	// concurrent readers
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		for i := 0; i < 100; i++ {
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
