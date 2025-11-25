package bmdb

import (
	"sync"
	"sync/atomic"
)

// EntryStatus represents the Entry status in the current Tx
type EntryStatus = uint8

const (
	// NotFoundEntry means there is no changes for this entry in current Tx
	NotFoundEntry EntryStatus = 0
	// EntryDeleted means this Entry has been deleted in the current Tx
	EntryDeleted EntryStatus = 1
	// EntryUpdated means this Entry has been updated in the current Tx
	EntryUpdated EntryStatus = 2
)

// BucketStatus represents the current status of bucket in current Tx
type BucketStatus = uint8

const (
	// BucketStatusExistAlready means this bucket already exists
	BucketStatusExistAlready = 1
	// BucketStatusDeleted means this bucket is already deleted
	BucketStatusDeleted = 2
	// BucketStatusNew means this bucket is created in current Tx
	BucketStatusNew = 3
	// BucketStatusUpdated means this bucket is updated in current Tx
	BucketStatusUpdated = 4
	// BucketStatusUnknown means this bucket doesn't exist
	BucketStatusUnknown = 5
)

// pendingBucketList the uncommitted bucket changes in this Tx
type pendingBucketList map[Ds]map[BucketName]*Bucket

// pendingEntriesInBTree means the changes Entries in DataStructureBTree in the Tx
type pendingEntriesInBTree map[BucketName]map[string]*Entry

// pendingEntryList the uncommitted Entry changes in this Tx
type pendingEntryList struct {
	entriesInBTree sync.Map // map[BucketName]map[string]*Entry
	entries        sync.Map // map[Ds]map[BucketName][]*Entry
	size           int64    // atomic
}

// newPendingEntriesList create a new pendingEntryList object for a Tx
func newPendingEntriesList() *pendingEntryList {
	pending := &pendingEntryList{
		size: 0,
	}
	return pending
}

// submitEntry submit an entry into pendingEntryList
func (pending *pendingEntryList) submitEntry(ds Ds, bucket string, e *Entry) {
	switch ds {
	case DataStructureBTree:
		val, _ := pending.entriesInBTree.LoadOrStore(bucket, &sync.Map{})
		entriesMap := val.(*sync.Map)
		if _, loaded := entriesMap.LoadOrStore(string(e.Key), e); !loaded {
			atomic.AddInt64(&pending.size, 1)
		}
	default:
		val, _ := pending.entries.LoadOrStore(ds, &sync.Map{})
		dsMap := val.(*sync.Map)
		val2, _ := dsMap.LoadOrStore(bucket, &[]*Entry{})
		entries := val2.(*[]*Entry)
		*entries = append(*entries, e)
		dsMap.Store(bucket, entries)
		atomic.AddInt64(&pending.size, 1)
	}
}

// rangeBucket input a range handler function f and call it with every bucket in pendingBucketList
func (p pendingBucketList) rangeBucket(f func(bucket *Bucket) error) error {
	for _, bucketsInDs := range p {
		for _, bucket := range bucketsInDs {
			err := f(bucket)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// toList collect all the entries in pendingEntryList to a list.
func (pending *pendingEntryList) toList() []*Entry {
	list := make([]*Entry, 0, atomic.LoadInt64(&pending.size))
	pending.entriesInBTree.Range(func(bucket, entriesMapAny interface{}) bool {
		entriesMap := entriesMapAny.(*sync.Map)
		entriesMap.Range(func(_, entryAny interface{}) bool {
			entry := entryAny.(*Entry)
			list = append(list, entry)
			return true
		})
		return true
	})
	pending.entries.Range(func(dsAny, dsMapAny interface{}) bool {
		dsMap := dsMapAny.(*sync.Map)
		dsMap.Range(func(bucketAny, entriesAny interface{}) bool {
			entries := entriesAny.(*[]*Entry)
			list = append(list, *entries...)
			return true
		})
		return true
	})
	return list
}

// Size returns the current pending size
func (pending *pendingEntryList) Size() int64 {
	return atomic.LoadInt64(&pending.size)
}

// RangeBTree invokes f for each bucket in entriesInBTree
func (pending *pendingEntryList) RangeBTree(f func(bucket string, entries *sync.Map) bool) {
	pending.entriesInBTree.Range(func(k, v interface{}) bool {
		bucket := k.(string)
		entries := v.(*sync.Map)
		return f(bucket, entries)
	})
}

// RangeEntries invokes f for each ds and bucket in entries
func (pending *pendingEntryList) RangeEntries(f func(ds Ds, bucket string, entries []*Entry) bool) {
	pending.entries.Range(func(k, v interface{}) bool {
		ds := k.(Ds)
		dsMap := v.(*sync.Map)
		cont := true
		dsMap.Range(func(bk, be interface{}) bool {
			bucket := bk.(string)
			entries := be.(*[]*Entry)
			cont = f(ds, bucket, *entries)
			return cont
		})
		return cont
	})
}
