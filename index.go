// Copyright 2022 The bmdb Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bmdb

type IdxType interface {
	BTree | Set | SortedSet | List
}

type defaultOp[T IdxType] struct {
	idx map[BucketId]*T
}

func (op *defaultOp[T]) computeIfAbsent(id BucketId, f func() *T) *T {
	if i, isExist := op.idx[id]; isExist {
		return i
	}
	i := f()
	op.idx[id] = i
	return i
}

func (op *defaultOp[T]) delete(id BucketId) {
	delete(op.idx, id)
}

func (op *defaultOp[T]) exist(id BucketId) (*T, bool) {
	i, isExist := op.idx[id]
	return i, isExist
}

func (op *defaultOp[T]) getIdxLen() int {
	return len(op.idx)
}

func (op *defaultOp[T]) rangeIdx(f func(elem *T)) {
	for _, t := range op.idx {
		f(t)
	}
}

type ListIdx struct {
	*defaultOp[List]
}

func (idx ListIdx) getWithDefault(id BucketId) *List {
	return idx.defaultOp.computeIfAbsent(id, func() *List {
		return NewList()
	})
}

// getOrCreateList ensures a concrete List exists for the bucket and also
// guarantees an AtomicList snapshot is created and cached. Callers that
// intend to mutate or access lists through the AtomicList should use this
// method to avoid races where a concrete List exists but no atomic snapshot
// has yet been initialized.
func (idx *index) getOrCreateList(id BucketId) *List {
	l := idx.list.getWithDefault(id)
	if _, ok := idx.atomicLists[id]; !ok {
		idx.atomicLists[id] = NewAtomicList(l)
	}
	return l
}

type BTreeIdx struct {
	*defaultOp[BTree]
}

func (idx BTreeIdx) getWithDefault(id BucketId) *BTree {
	return idx.defaultOp.computeIfAbsent(id, func() *BTree {
		return NewBTree()
	})
}

type SetIdx struct {
	*defaultOp[Set]
}

func (idx SetIdx) getWithDefault(id BucketId) *Set {
	return idx.defaultOp.computeIfAbsent(id, func() *Set {
		return NewSet()
	})
}

type SortedSetIdx struct {
	*defaultOp[SortedSet]
}

func (idx SortedSetIdx) getWithDefault(id BucketId, db *DB) *SortedSet {
	return idx.defaultOp.computeIfAbsent(id, func() *SortedSet {
		return NewSortedSet(db)
	})
}

type index struct {
	list      ListIdx
	bTree     BTreeIdx
	set       SetIdx
	sortedSet SortedSetIdx
	// atomic snapshots for per-bucket BTree for lock-free reads
	atomicBTrees map[BucketId]*AtomicBTree
	// per-bucket atomic zset instances (lazily created by getAtomicZSet)
	atomicZSets map[BucketId]*AtomicZSet
	// per-bucket atomic list instances (lazily created by getAtomicList)
	atomicLists map[BucketId]*AtomicList
	// per-bucket atomic set instances (lazily created by getAtomicSet)
	atomicSets map[BucketId]*AtomicSet
	// per-bucket atomic fulltext inverted indexes
	fulltext map[BucketId]*AtomicFulltext
	// per-bucket fulltext bookkeeping: mapping key->docID and docID->terms
	fulltextDocIDs    map[BucketId]map[string]uint32
	fulltextDocTerms  map[BucketId]map[uint32][]string
	fulltextNextDocID map[BucketId]uint32
	// (reserved for future index types)
	_ struct{}
}

func newIndex() *index {
	i := new(index)
	i.list = ListIdx{&defaultOp[List]{idx: map[BucketId]*List{}}}
	i.bTree = BTreeIdx{&defaultOp[BTree]{idx: map[BucketId]*BTree{}}}
	i.set = SetIdx{&defaultOp[Set]{idx: map[BucketId]*Set{}}}
	i.sortedSet = SortedSetIdx{&defaultOp[SortedSet]{idx: map[BucketId]*SortedSet{}}}
	i.atomicBTrees = make(map[BucketId]*AtomicBTree)
	i.atomicZSets = make(map[BucketId]*AtomicZSet)
	i.fulltext = make(map[BucketId]*AtomicFulltext)
	i.fulltextDocIDs = make(map[BucketId]map[string]uint32)
	i.fulltextDocTerms = make(map[BucketId]map[uint32][]string)
	i.fulltextNextDocID = make(map[BucketId]uint32)
	// atomic lists map
	i.atomicLists = make(map[BucketId]*AtomicList)
	i.atomicSets = make(map[BucketId]*AtomicSet)
	// no fulltext indexes initialized here
	// atomic lists
	// Note: we don't yet create atomic lists for every bucket until needed.
	// We'll lazily initialize them when migrating list usage.
	// Use map[BucketId]*AtomicList to hold snapshots.
	// (not strictly necessary for stage1, but added for future migration)
	// _ = make(map[BucketId]*AtomicList)
	return i
}

// (no fulltext wiring present)

// (placeholder) getAtomicList - not used yet. Kept to make future migration simpler.
func (idx *index) getAtomicList(id BucketId) *AtomicList {
	// Always ensure an AtomicList exists for the bucket and return it.
	// Creating the AtomicList lazily avoids surprises for callers that
	// expect an atomic snapshot to be present. This is the first step
	// toward enforcing atomic-only mutations: callers can rely on the
	// presence of an AtomicList and use its COW methods instead of
	// mutating concrete lists directly.
	if al, ok := idx.atomicLists[id]; ok {
		return al
	}
	// Ensure a concrete list exists (getWithDefault will create one if
	// missing) and create an atomic snapshot from it.
	l := idx.list.getWithDefault(id)
	al := NewAtomicList(l)
	idx.atomicLists[id] = al
	return al
}

func (idx *index) getAtomicBTree(id BucketId) *AtomicBTree {
	if ab, ok := idx.atomicBTrees[id]; ok {
		return ab
	}
	// Only create an atomic snapshot if a concrete BTree exists for this bucket.
	if bt, ok := idx.bTree.exist(id); ok {
		ab := NewAtomicBTree(bt)
		idx.atomicBTrees[id] = ab
		return ab
	}
	return nil
}

func (idx *index) getAtomicSet(id BucketId) *AtomicSet {
	// Only return an atomic snapshot if a concrete Set exists for this bucket.
	if s, ok := idx.set.exist(id); ok {
		if as, ok2 := idx.atomicSets[id]; ok2 {
			return as
		}
		as := NewAtomicSet(s)
		idx.atomicSets[id] = as
		return as
	}
	return nil
}

func (idx *index) getAtomicZSet(id BucketId, db *DB) *AtomicZSet {
	// Only return an atomic snapshot when a concrete SortedSet exists for
	// this bucket. Creating or caching an empty AtomicZSet for missing
	// buckets causes reads to observe an empty snapshot while the concrete
	// index may later be populated, leading to semantic mismatches. For
	// correctness we construct a fresh AtomicZSet from the current concrete
	// SortedSet if present; do not create a placeholder when absent.
	if zs, ok := idx.sortedSet.exist(id); ok {
		// Return a fresh snapshot built from the current concrete SortedSet.
		return NewAtomicZSet(zs)
	}
	return nil
}

func (idx *index) getFulltext(id BucketId) *AtomicFulltext {
	if f, ok := idx.fulltext[id]; ok {
		return f
	}
	f := NewAtomicFulltext(nil)
	idx.fulltext[id] = f
	return f
}

// assignDocID returns an existing docID for key or assigns a new one.
func (idx *index) assignDocID(bucket BucketId, key string) uint32 {
	if _, ok := idx.fulltextDocIDs[bucket]; !ok {
		idx.fulltextDocIDs[bucket] = make(map[string]uint32)
	}
	if _, ok := idx.fulltextDocTerms[bucket]; !ok {
		idx.fulltextDocTerms[bucket] = make(map[uint32][]string)
	}
	if id, ok := idx.fulltextDocIDs[bucket][key]; ok {
		return id
	}
	next := idx.fulltextNextDocID[bucket] + 1
	if next == 0 {
		next = 1
	}
	idx.fulltextNextDocID[bucket] = next
	idx.fulltextDocIDs[bucket][key] = next
	return next
}

func (idx *index) lookupDocID(bucket BucketId, key string) (uint32, bool) {
	if m, ok := idx.fulltextDocIDs[bucket]; ok {
		id, ok2 := m[key]
		return id, ok2
	}
	return 0, false
}

func (idx *index) deleteDocID(bucket BucketId, key string) {
	if m, ok := idx.fulltextDocIDs[bucket]; ok {
		if id, ok2 := m[key]; ok2 {
			delete(m, key)
			if tm, ok3 := idx.fulltextDocTerms[bucket]; ok3 {
				delete(tm, id)
			}
		}
	}
}

func (idx *index) setDocTerms(bucket BucketId, docID uint32, terms []string) {
	if _, ok := idx.fulltextDocTerms[bucket]; !ok {
		idx.fulltextDocTerms[bucket] = make(map[uint32][]string)
	}
	idx.fulltextDocTerms[bucket][docID] = terms
}

func (idx *index) getDocTerms(bucket BucketId, docID uint32) ([]string, bool) {
	if tm, ok := idx.fulltextDocTerms[bucket]; ok {
		t, ok2 := tm[docID]
		return t, ok2
	}
	return nil, false
}

// ExportZSetRetryMetrics returns a map of bucketId -> (per-key retry metrics, totalRetries)
// The per-key retry metrics is itself a map[string]int64.
func (idx *index) ExportZSetRetryMetrics() map[BucketId]struct {
	Metrics map[string]int64
	Total   int64
} {
	res := make(map[BucketId]struct {
		Metrics map[string]int64
		Total   int64
	})
	for bid, az := range idx.atomicZSets {
		if az == nil {
			continue
		}
		metrics, total := az.GetRetryMetrics()
		res[bid] = struct {
			Metrics map[string]int64
			Total   int64
		}{Metrics: metrics, Total: total}
	}
	return res
}
