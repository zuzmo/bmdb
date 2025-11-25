package fulltext

import (
	"sync"

	"github.com/RoaringBitmap/roaring"
)

// Fulltext is a minimal inverted-index mapping term -> posting bitmap.
// It's intended to be stored in the DB's in-memory index registry (like Set/List)
// so reads/writes are consistent with other indexes.
type Fulltext struct {
	mu sync.RWMutex
	M  map[string]*roaring.Bitmap
}

// NewFulltext constructs an empty Fulltext index.
func NewFulltext() *Fulltext {
	return &Fulltext{M: make(map[string]*roaring.Bitmap)}
}

// Add inserts docID into the posting list for term.
func (f *Fulltext) Add(term string, docID uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	bm, ok := f.M[term]
	if !ok {
		bm = roaring.New()
		f.M[term] = bm
	}
	bm.Add(docID)
}

// Remove removes docID from the posting list for term.
func (f *Fulltext) Remove(term string, docID uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if bm, ok := f.M[term]; ok {
		bm.Remove(docID)
		if bm.IsEmpty() {
			delete(f.M, term)
		}
	}
}

// GetPosting returns a clone of the posting bitmap for term (or nil).
func (f *Fulltext) GetPosting(term string) *roaring.Bitmap {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if bm, ok := f.M[term]; ok {
		return roaring.BitmapOf(bm.ToArray()...)
	}
	return nil
}

// SearchAnd returns the intersection of postings for the provided terms.
// Caller may modify the returned bitmap.
func (f *Fulltext) SearchAnd(terms []string) *roaring.Bitmap {
	if len(terms) == 0 {
		return roaring.New()
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	var res *roaring.Bitmap
	for _, t := range terms {
		bm, ok := f.M[t]
		if !ok {
			return roaring.New()
		}
		if res == nil {
			res = roaring.BitmapOf(bm.ToArray()...)
		} else {
			res.And(bm)
		}
	}
	if res == nil {
		return roaring.New()
	}
	return res
}
