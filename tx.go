// Copyright 2019 The bmdb Authors. All rights reserved.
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

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"

	"bmdb/crdt"

	"github.com/bwmarrin/snowflake"
	"github.com/xujiajun/utils/strconv2"
)

const (
	// txStatusRunning means the tx is running
	txStatusRunning = 1
	// txStatusCommitting means the tx is committing
	txStatusCommitting = 2
	// txStatusClosed means the tx is closed, ether committed or rollback
	txStatusClosed = 3
)

// Tx represents a transaction.
type Tx struct {
	id                uint64
	db                *DB
	writable          bool
	status            atomic.Value
	pendingWrites     *pendingEntryList
	size              int64
	pendingBucketList pendingBucketList
}

type txnCb struct {
	commit func() error
	user   func(error)
	err    error
}

func runTxnCallback(cb *txnCb) {
	switch {
	case cb == nil:
		panic("tx callback is nil")
	case cb.user == nil:
		panic("Must have caught a nil callback for tx.CommitWith")
	case cb.err != nil:
		cb.user(cb.err)
	case cb.commit != nil:
		err := cb.commit()
		cb.user(err)
	default:
		cb.user(nil)
	}
}

// Begin opens a new transaction.
// Multiple read-only transactions can be opened at the same time but there can
// only be one read/write transaction at a time. Attempting to open a read/write
// transactions while another one is in progress will result in blocking until
// the current read/write transaction is completed.
// All transactions must be closed by calling Commit() or Rollback() when done.
func (db *DB) Begin(writable bool) (tx *Tx, err error) {
	tx, err = newTx(db, writable)
	if err != nil {
		return nil, err
	}

	// Acquire the DB lock here so Commit()'s deferred unlock has a matching
	// lock. For writable transactions this is required for correctness. We
	// keep the original behavior of locking at Begin so callers using Begin
	// directly (not via managed/Update) remain compatible.
	tx.lock()
	tx.setStatusRunning()
	if db.closed {
		tx.setStatusClosed()
		tx.unlock()
		return nil, ErrDBClosed
	}

	return
}

// newTx returns a newly initialized Tx object at given writable.
func newTx(db *DB, writable bool) (tx *Tx, err error) {
	var txID uint64

	tx = &Tx{
		db:                db,
		writable:          writable,
		pendingWrites:     newPendingEntriesList(),
		pendingBucketList: make(map[Ds]map[BucketName]*Bucket),
	}

	txID, err = tx.getTxID()
	if err != nil {
		return nil, err
	}

	tx.id = txID

	return
}

func (tx *Tx) CommitWith(cb func(error)) {
	if cb == nil {
		panic("Nil callback provided to CommitWith")
	}

	if tx.pendingWrites.Size() == 0 {
		// Do not run these callbacks from here, because the CommitWith and the
		// callback might be acquiring the same locks. Instead run the callback
		// from another goroutine.
		go runTxnCallback(&txnCb{user: cb, err: nil})
		return
	}
	// defer tx.setStatusClosed()  //must not add this code because another process is also accessing tx
	commitCb, err := tx.commitAndSend()
	if err != nil {
		go runTxnCallback(&txnCb{user: cb, err: err})
		return
	}

	go runTxnCallback(&txnCb{user: cb, commit: commitCb})
}

func (tx *Tx) commitAndSend() (func() error, error) {
	req, err := tx.db.sendToWriteCh(tx)
	if err != nil {
		return nil, err
	}
	ret := func() error {
		err := req.Wait()
		return err
	}

	return ret, nil
}

func (tx *Tx) checkSize() error {
	count := tx.pendingWrites.Size()
	if int64(count) >= tx.db.getMaxBatchCount() || tx.size >= tx.db.getMaxBatchSize() {
		return ErrTxnTooBig
	}

	return nil
}

// getTxID returns the tx id.
func (tx *Tx) getTxID() (id uint64, err error) {
	node, err := snowflake.NewNode(tx.db.opt.NodeNum)
	if err != nil {
		return 0, err
	}

	id = uint64(node.Generate().Int64())

	return
}

// Commit commits the transaction, following these steps:
//
// 1. check the length of pendingWrites.If there are no writes, return immediately.
//
// 2. check if the ActiveFile has not enough space to store entry. if not, call rotateActiveFile function.
//
// 3. write pendingWrites to disk, if a non-nil error,return the error.
//
// 4. build Hint index.
//
// 5. Unlock the database and clear the db field.
func (tx *Tx) Commit() (err error) {
	if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
		log.Printf("tx %d: Commit start pending=%d buckets=%d", tx.id, tx.pendingWrites.Size(), len(tx.pendingBucketList))
	}
	defer func() {
		if err != nil {
			tx.handleErr(err)
		}
		tx.unlock()
		tx.db = nil

		tx.pendingWrites = nil
	}()
	if tx.isClosed() {
		return ErrCannotCommitAClosedTx
	}

	if tx.db == nil {
		tx.setStatusClosed()
		return ErrDBClosed
	}

	var curWriteCount int64
	// reservedSlots is a function-scoped counter of slots we durably reserved
	// prior to heavy checks. It must be visible to the post-commit consumer.
	var reservedSlots int64 = 0
	if tx.db.opt.MaxWriteRecordCount > 0 {
		// Only use the deterministic in-process allocator as the single source
		// of truth for capacity. Compute curWriteCount and try to acquire the
		// required tokens. If acquisition fails, reject immediately. No
		// fallback heuristics or counter observations are permitted.
		var perBucketNet map[BucketId]int64
		curWriteCount, perBucketNet, err = tx.getNewAddRecordCount()
		if err != nil {
			return err
		}

		if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
			log.Printf("tx %d: allocator-only write-limit check curWriteCount=%d perBucketNet=%v Max=%d", tx.id, curWriteCount, perBucketNet, tx.db.opt.MaxWriteRecordCount)
		}

		if curWriteCount > 0 {
			if tx.db == nil || tx.db.slotAllocator == nil {
				// No allocator available while a max is configured: reject.
				return ErrTxnExceedWriteLimit
			}
			if !tx.db.slotAllocator.Acquire(curWriteCount) {
				if tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs {
					log.Printf("tx %d: allocator denied %d tokens -> rejecting", tx.id, curWriteCount)
				}
				return ErrTxnExceedWriteLimit
			}
			reservedSlots = curWriteCount
			// Defer must read the live reservedSlots variable so that we can
			// zero it after successful commit to indicate tokens were
			// consumed. Capturing a copy would always release tokens.
			defer func() {
				if reservedSlots <= 0 {
					return
				}
				tx.db.slotAllocator.Release(reservedSlots)
			}()
		}
	}

	// Diagnostic: print the computed curWriteCount used for the check
	// Note: do not reference or update authoritative counters here — the
	// allocator is the single source of truth for capacity enforcement.
	if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
		log.Printf("tx %d: write-limit diag curWriteCount=%d Max=%d pendingWrites=%d",
			tx.id, curWriteCount, tx.db.opt.MaxWriteRecordCount, tx.pendingWrites.Size())
	}

	tx.setStatusCommitting()
	defer tx.setStatusClosed()

	writesBucketLen := len(tx.pendingBucketList)
	if tx.pendingWrites.Size() == 0 && writesBucketLen == 0 {
		return nil
	}

	// Pre-append relevant ops to the CRDT log before performing datafile writes
	// when the CRDT subsystem is available. We unlock around IO to avoid
	// blocking other transactions.
	if tx.db.crdtLog != nil && tx.db.crdtManager != nil {
		pendingWriteList := tx.pendingWrites.toList()
		type opWithBid struct {
			op  crdt.Op
			bid BucketId
		}
		opsWithBid := make([]opWithBid, 0, len(pendingWriteList))
		for _, entry := range pendingWriteList {
			bid := entry.Meta.BucketId
			// resolve bucket name for CRDT op key to allow replay mapping via BucketManager
			bkt, _ := tx.db.bm.GetBucketById(uint64(bid))
			bucketName := ""
			if bkt != nil {
				bucketName = bkt.Name
			}
			switch entry.Meta.Ds {
			case DataStructureBTree:
				// Key is the user key bytes for KV entries.
				kvName := string(entry.Key)
				key := fmt.Sprintf("B%d|%d|%s:%s", bid, DataStructureBTree, bucketName, kvName)
				if entry.Meta.Flag == DataSetFlag {
					opsWithBid = append(opsWithBid, opWithBid{op: crdt.Op{Type: "kv:set", Key: key, Value: append([]byte(nil), entry.Value...), Actor: fmt.Sprintf("%d", tx.id), Seq: tx.id}, bid: bid})
				} else if entry.Meta.Flag == DataDeleteFlag {
					opsWithBid = append(opsWithBid, opWithBid{op: crdt.Op{Type: "kv:del", Key: key, Value: nil, Actor: fmt.Sprintf("%d", tx.id), Seq: tx.id}, bid: bid})
				}

			case DataStructureSet:
				setName := string(entry.Key)
				// key format (new): "B<bid>|<ds>|<bucketName>:<subkey>"
				// we include authoritative bucket id so replay can map directly
				key := fmt.Sprintf("B%d|%d|%s:%s", bid, DataStructureSet, bucketName, setName)
				if entry.Meta.Flag == DataSetFlag {
					opsWithBid = append(opsWithBid, opWithBid{op: crdt.Op{Type: "set:add", Key: key, Value: append([]byte(nil), entry.Value...), Actor: fmt.Sprintf("%d", tx.id), Seq: tx.id}, bid: bid})
				} else if entry.Meta.Flag == DataDeleteFlag {
					opsWithBid = append(opsWithBid, opWithBid{op: crdt.Op{Type: "set:rem", Key: key, Value: append([]byte(nil), entry.Value...), Actor: fmt.Sprintf("%d", tx.id), Seq: tx.id}, bid: bid})
				}
			case DataStructureList:
				// entry.Key for lists is encoded with an 8-byte seq prefix; decode
				// it to obtain the user-visible list name for CRDT op keys.
				decodedKey, _ := decodeListKey(entry.Key)
				listName := string(decodedKey)
				key := fmt.Sprintf("B%d|%d|%s:%s", bid, DataStructureList, bucketName, listName)
				if entry.Meta.Flag == DataLPushFlag || entry.Meta.Flag == DataRPushFlag {
					opsWithBid = append(opsWithBid, opWithBid{op: crdt.Op{Type: "list:append", Key: key, Value: append([]byte(nil), entry.Value...), Actor: fmt.Sprintf("%d", tx.id), Seq: tx.id}, bid: bid})
				}
			}
		}

		if len(opsWithBid) > 0 {
			if tx.db != nil && tx.db.opt.CRDTDebugLogs {
				for _, ob := range opsWithBid {
					log.Printf("tx %d: crdt op queued type=%s key=%s bid=%d", tx.id, ob.op.Type, ob.op.Key, ob.bid)
				}
			}

			// Persist each op as a special datafile Entry with Ds=DataStructureCRDTOp.
			// We write through the normal tx.writeData path so the op is stored in
			// the same WAL/segment files and benefits from ActiveFile.rwManager
			// durability semantics. Do the writes without holding the DB lock.
			tx.unlock()
			for _, ob := range opsWithBid {
				// serialize op
				b, merr := crdt.MarshalOp(ob.op)
				if merr != nil {
					tx.lock()
					return merr
				}

				// build special entry
				meta := NewMetaData().WithTimeStamp(tx.id).WithKeySize(uint32(0)).WithValueSize(uint32(len(b))).WithFlag(DataSetFlag).
					WithTTL(Persistent).WithStatus(UnCommitted).WithDs(uint16(DataStructureCRDTOp)).WithTxID(tx.id).WithBucketId(ob.bid)
				e := NewEntry().WithKey([]byte("CRDTOP")).WithMeta(meta).WithValue(b)

				// encode and write via ActiveFile.Reserve + WriteAt. We avoid
				// calling tx.writeData here because tx.writeData may perform a
				// Sync based on SyncEnable which would fsync every op. The
				// previous op-log used CRDTSyncOnAppend to control fsync; to
				// preserve that behavior only call Sync when CRDTSyncOnAppend
				// is set.
				enc := e.Encode()
				// If a single encoded op entry is larger than the configured segment
				// size we cannot place it into any segment. Instead, fall back to
				// the external CRDT log (op.log) which is not constrained by the
				// segment size. This preserves durability while avoiding infinite
				// rotation loops on tiny segment sizes used by tests.
				if int64(len(enc)) > tx.db.opt.SegmentSize {
					if tx.db != nil && tx.db.crdtLog != nil {
						if tx.db != nil && tx.db.opt.CRDTDebugLogs {
							log.Printf("tx %d: crdt op too large for segment (%d > %d), appending to external log", tx.id, len(enc), tx.db.opt.SegmentSize)
						}
						if _, aerr := tx.db.crdtLog.Append(ob.op); aerr != nil {
							tx.lock()
							return aerr
						}
						if tx.db.opt.CRDTSyncOnAppend {
							if serr := tx.db.crdtLog.Sync(); serr != nil {
								tx.lock()
								return serr
							}
						}
						// apply locally to manager using the known bucket id (subkey extraction)
						subkey := ""
						if idx := strings.LastIndex(ob.op.Key, ":"); idx >= 0 {
							subkey = ob.op.Key[idx+1:]
						}
						lop := ob.op
						lop.Key = subkey
						if err := tx.db.crdtManager.Apply(lop, int(ob.bid)); err != nil {
							tx.lock()
							return err
						}
						// continue to next op
						continue
					}
					// if no external log is available, return the oversize error
					tx.lock()
					return ErrDataSizeExceed
				}
				for {
					off, ok := tx.db.ActiveFile.Reserve(int64(len(enc)), tx.db.opt.SegmentSize)
					if !ok {
						// not enough space, rotate and retry
						tx.lock()
						if err := tx.rotateActiveFile(); err != nil {
							return err
						}
						tx.unlock()
						continue
					}

					if _, werr := tx.db.ActiveFile.WriteAt(enc, off); werr == nil {
						if tx.db != nil && tx.db.opt.CRDTDebugLogs {
							log.Printf("tx %d: persisted crdt op at fid=%d off=%d type=%s key=%s", tx.id, tx.db.ActiveFile.fileID, off, ob.op.Type, ob.op.Key)
						}
						break
					} else {
						tx.lock()
						return werr
					}
				}

				// optionally Sync the active file to provide similar guarantees as
				// the former separate op.log Sync option.
				if tx.db.opt.CRDTSyncOnAppend {
					if serr := tx.db.ActiveFile.rwManager.Sync(); serr != nil {
						tx.lock()
						return serr
					}
				}

				// apply locally to manager using the known bucket id (subkey extraction)
				subkey := ""
				if idx := strings.LastIndex(ob.op.Key, ":"); idx >= 0 {
					subkey = ob.op.Key[idx+1:]
				}
				lop := ob.op
				lop.Key = subkey
				if err := tx.db.crdtManager.Apply(lop, int(ob.bid)); err != nil {
					tx.lock()
					return err
				}
			}
			tx.lock()
		}
	}

	buff := tx.allocCommitBuffer()
	defer tx.db.commitBuffer.Reset()

	var records []*Record

	pendingWriteList := tx.pendingWrites.toList()
	lastIndex := len(pendingWriteList) - 1

	type stagedEntry struct {
		entry *Entry
		start int
		size  int
	}

	staged := make([]stagedEntry, 0)

	for i := 0; i < len(pendingWriteList); i++ {
		entry := pendingWriteList[i]
		entrySize := entry.Size()
		if entrySize > tx.db.opt.SegmentSize {
			return ErrDataSizeExceed
		}

		// If adding this entry will exceed segment size, flush current buffer first.
		if tx.db.ActiveFile.ActualSize+int64(buff.Len())+entrySize > tx.db.opt.SegmentSize {
			// flush
			if buff.Len() > 0 {
				// try to write buffer; if not enough space, rotate and retry
				for {
					// perform durable write without holding DB lock; release and reacquire
					tx.unlock()
					if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
						log.Printf("tx %d: writing %d bytes to datafile", tx.id, buff.Len())
					}
					baseOff, _, werr := tx.writeData(buff.Bytes())
					tx.lock()
					if werr == nil {
						// success
						for _, s := range staged {
							recOff := baseOff + int64(s.start)
							record := tx.db.createRecordByModeWithFidAndOff(tx.db.ActiveFile.fileID, uint64(recOff), s.entry)
							if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
								log.Printf("tx %d: appended record for key=%s at off=%d fid=%d", tx.id, string(s.entry.Key), recOff, tx.db.ActiveFile.fileID)
							}
							if tx.db.getHintKeyAndRAMIdxCacheSize() > 0 && tx.db.opt.EntryIdxMode == HintKeyAndRAMIdxMode {
								tx.db.hintKeyAndRAMIdxModeLru.Add(record, s.entry)
							}
							records = append(records, record)
						}
						buff.Reset()
						staged = staged[:0]
						break
					}
					if werr.Error() == "not enough file space" {
						// rotate and retry -- rotation must happen while holding DB lock
						if err := tx.rotateActiveFile(); err != nil {
							return err
						}
						continue
					}
					return werr
				}
			}
		}

		// mark last entry committed
		if i == lastIndex {
			entry.Meta.Status = Committed
		}

		// append encoded entry to buffer and record its start
		enc := entry.Encode()
		start := buff.Len()
		if _, err := buff.Write(enc); err != nil {
			return err
		}
		staged = append(staged, stagedEntry{entry: entry, start: start, size: len(enc)})

		// if last entry, flush remaining buffer
		if i == lastIndex && buff.Len() > 0 {
			for {
				// perform durable write without holding DB lock; release and reacquire
				tx.unlock()
				// Advisory per-key counters and external counter logs were removed
				// when migrating to allocator-only enforcement. No-op here.
				baseOff, _, werr := tx.writeData(buff.Bytes())
				tx.lock()
				if werr == nil {
					for _, s := range staged {
						recOff := baseOff + int64(s.start)
						record := tx.db.createRecordByModeWithFidAndOff(tx.db.ActiveFile.fileID, uint64(recOff), s.entry)
						if tx.db != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
							log.Printf("tx %d: appended record for key=%s at off=%d fid=%d", tx.id, string(s.entry.Key), recOff, tx.db.ActiveFile.fileID)
						}
						if tx.db.getHintKeyAndRAMIdxCacheSize() > 0 && tx.db.opt.EntryIdxMode == HintKeyAndRAMIdxMode {
							tx.db.hintKeyAndRAMIdxModeLru.Add(record, s.entry)
						}
						records = append(records, record)
					}
					buff.Reset()
					staged = staged[:0]
					break
				}
				if werr.Error() == "not enough file space" {
					if err := tx.rotateActiveFile(); err != nil {
						return err
					}
					continue
				}
				return werr
			}
		}
	}

	if err := tx.SubmitBucket(); err != nil {
		return err
	}

	if tx.db != nil && tx.db.opt.CRDTDebugLogs {
		log.Printf("tx %d: building idxes records=%d entries=%d", tx.id, len(records), len(pendingWriteList))
	}
	if err := tx.buildIdxes(records, pendingWriteList); err != nil {
		return err
	}
	// Finalize commit: do not update any authoritative counters here. The
	// allocator tokens are the only enforcement mechanism. Clear reserved
	// tokens (they were consumed by the successful commit) and release any
	// tokens freed by deletions (negative net change).
	if tx.db != nil {
		if reservedSlots > 0 {
			// consumed by commit; prevent deferred release
			reservedSlots = 0
		}

		if curWriteCount < 0 && tx.db.slotAllocator != nil {
			release := -curWriteCount
			if release > 0 {
				tx.db.slotAllocator.Release(release)
			}
		}
	}

	if err := tx.buildBucketInIndex(); err != nil {
		return err
	}

	// Post-commit diagnostic: report allocator-based capacity metrics only.
	// The allocator is the single source of truth for write capacity; do not
	// consult authoritative index counts here.
	if tx.db != nil && tx.db.slotAllocator != nil {
		avail := tx.db.slotAllocator.Available()
		max := tx.db.opt.MaxWriteRecordCount
		used := int64(0)
		if max > 0 {
			used = max - avail
		}
		if tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs {
			log.Printf("SNAPSHOT-POST-COMMIT: tx %d allocator_used=%d available=%d max=%d", tx.id, used, avail, max)
		}
	}

	return nil
}

// simulateGlobalMaxIncrease applies the pending entries in their pending order
// across all data structures and tracks the maximum global stored-records
// total observed. It returns (maxTotal - initialTotal). The simulation uses
// authoritative/atomic snapshots for initial sizes where available.
func (tx *Tx) simulateGlobalMaxIncrease(pendingList []*Entry) (int64, error) {
	// For allocator-only mode we no longer consult a global authoritative
	// stored-records total. The simulator will report the maximum observed
	// total across the touched keys (relative to zero) so callers must not
	// treat this as a persisted/global counter. This avoids any reliance on
	// authoritative counts for diagnostics or enforcement.
	tota := int64(0)

	// Under allocator-only policy we do not consult authoritative index
	// state. Start simulations from an empty baseline for touched keys.
	touchedKeys := make(map[BucketId]map[string]struct{})
	for _, e := range pendingList {
		if e.Meta.Ds != DataStructureList {
			continue
		}
		b := e.Meta.BucketId
		var userKey string
		if e.Meta.Flag == DataLTrimFlag {
			newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
			userKey = newKey
		} else {
			dk, _ := decodeListKey(e.Key)
			userKey = string(dk)
		}
		if _, ok := touchedKeys[b]; !ok {
			touchedKeys[b] = make(map[string]struct{})
		}
		touchedKeys[b][userKey] = struct{}{}
	}

	// initialize per-key sizes to zero (do not read indexes)
	perKeySize := make(map[BucketId]map[string]int)
	for bid, m := range touchedKeys {
		perKeySize[bid] = make(map[string]int)
		for k := range m {
			perKeySize[bid][k] = 0
		}
	}

	// current global total and max tracker
	currentTotal := tota
	maxTotal := currentTotal

	// helper to change a key's size and update totals
	changeKeySize := func(bid BucketId, key string, delta int) {
		if _, ok := perKeySize[bid]; !ok {
			perKeySize[bid] = make(map[string]int)
		}
		before := perKeySize[bid][key]
		perKeySize[bid][key] = before + delta
		currentTotal += int64(delta)
		if currentTotal > maxTotal {
			maxTotal = currentTotal
		}
	}

	// apply entries in pending order
	for _, e := range pendingList {
		switch e.Meta.Ds {
		case DataStructureList:
			var userKey string
			if e.Meta.Flag == DataLTrimFlag {
				newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
				userKey = newKey
			} else {
				dk, _ := decodeListKey(e.Key)
				userKey = string(dk)
			}
			// compute delta for this entry conservatively similar to getListEntryNewAddRecordCount
			switch e.Meta.Flag {
			case DataLPushFlag, DataRPushFlag:
				changeKeySize(e.Meta.BucketId, userKey, 1)
			case DataLPopFlag, DataRPopFlag:
				// only decrement if current > 0
				if perKeySize[e.Meta.BucketId][userKey] > 0 {
					changeKeySize(e.Meta.BucketId, userKey, -1)
				}
			case DataLRemByIndex:
				idxs, _ := UnmarshalInts(e.Value)
				// conservative: count valid indexes up to current size
				valid := 0
				for _, idx := range idxs {
					if idx >= 0 && idx < perKeySize[e.Meta.BucketId][userKey] {
						valid++
					}
				}
				if valid > 0 {
					changeKeySize(e.Meta.BucketId, userKey, -valid)
				}
			case DataLRemFlag:
				// cannot know exact removals without scanning values; be conservative
				// and assume none are removed (so no change) since we care about max growth
			case DataLTrimFlag:
				newKey, start := splitStringIntStr(string(e.Key), SeparatorForListKey)
				if newKey != userKey {
					break
				}
				end, _ := strconv2.StrToInt(string(e.Value))
				size := perKeySize[e.Meta.BucketId][userKey]
				if size == 0 {
					// remains zero
					break
				}
				s, en := start, end
				if s < 0 {
					s = size + s
				}
				if en < 0 {
					en = size + en
				}
				if s < 0 {
					s = 0
				}
				if en >= size {
					en = size - 1
				}
				newSize := 0
				if s <= en {
					newSize = en - s + 1
				}
				changeKeySize(e.Meta.BucketId, userKey, newSize-size)
			case DataExpireListFlag, DataDeleteFlag:
				// deletion sets to zero
				delta := -perKeySize[e.Meta.BucketId][userKey]
				if delta != 0 {
					changeKeySize(e.Meta.BucketId, userKey, delta)
				}
			}
		default:
			// for non-list ds compute per-entry delta using getEntryNewAddRecordCount
			if d, err := tx.getEntryNewAddRecordCount(e); err == nil {
				if d != 0 {
					// Attribute non-list deltas to a synthetic key so they affect the
					// global total but don't interfere with list-key simulations.
					changeKeySize(e.Meta.BucketId, "__nonlist__", int(d))
				}
			}
		}
	}

	// return the observed maximum increase over the initial authoritative total
	return maxTotal - tota, nil
}

// getNewAddRecordCount returns the total net record change and a map of per-bucket
// net changes produced by this transaction's pending writes.
func (tx *Tx) getNewAddRecordCount() (int64, map[BucketId]int64, error) {
	var total int64
	perBucket := make(map[BucketId]int64)

	// Conservative delta derivation derived only from pending entries.
	// Do not consult indexes or atomic snapshots. This may be over-
	// conservative but guarantees allocator-only enforcement without
	// fallback to authoritative counters.

	// iterate btree entries
	tx.pendingWrites.RangeBTree(func(bucket string, entries *sync.Map) bool {
		entries.Range(func(_, entryAny interface{}) bool {
			entry := entryAny.(*Entry)
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			total += curRecordCnt
			if perBucket != nil {
				b, berr := tx.db.bm.GetBucket(DataStructureBTree, bucket)
				if berr == nil {
					perBucket[b.Id] += curRecordCnt
				}
			}
			return true
		})
		return true
	})

	// iterate other ds entries
	tx.pendingWrites.RangeEntries(func(ds Ds, bucket string, entries []*Entry) bool {
		// For lists compute net change from pending operations only (no index reads)
		if ds == DataStructureList {
			b, err := tx.db.bm.GetBucket(DataStructureList, bucket)
			if err != nil {
				return false
			}
			bucketId := b.Id
			// simulate list ops from empty baseline
			delta, err := tx.simulateListNetChange(bucketId, entries)
			if err != nil {
				return false
			}
			total += delta
			if perBucket != nil {
				perBucket[bucketId] += delta
			}
			return true
		}

		for _, entry := range entries {
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			total += curRecordCnt
			if perBucket != nil {
				// resolve bucket id from entry meta
				bkt, berr := tx.db.bm.GetBucketById(entry.Meta.BucketId)
				if berr == nil && bkt != nil {
					perBucket[bkt.Id] += curRecordCnt
				}
			}
		}
		return true
	})

	return total, perBucket, nil
}

// getPositiveAddRecordCount computes the sum of only the positive additions
// that this transaction would add to the authoritative record count. This
// is used as a conservative fallback when the net-change calculation might
// undercount (for example, due to complex list ops where some entries are
// removals). We sum positive per-entry deltas and per-list-key positive
// deltas from simulateListNetChange.
func (tx *Tx) getPositiveAddRecordCount() (int64, error) {
	var total int64

	// iterate btree entries
	tx.pendingWrites.RangeBTree(func(bucket string, entries *sync.Map) bool {
		entries.Range(func(_, entryAny interface{}) bool {
			entry := entryAny.(*Entry)
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			if curRecordCnt > 0 {
				total += curRecordCnt
			}
			return true
		})
		return true
	})

	// iterate other ds entries
	tx.pendingWrites.RangeEntries(func(ds Ds, bucket string, entries []*Entry) bool {
		if ds == DataStructureList {
			// For lists, count each push operation as a positive addition. We
			// intentionally count per-entry pushes (LPush/RPush) rather than the
			// net-change so sequences that temporarily increase storage are
			// accounted for by this conservative metric.
			for _, e := range entries {
				if e.Meta.Flag == DataLPushFlag || e.Meta.Flag == DataRPushFlag {
					total += 1
				}
			}
			return true
		}

		for _, entry := range entries {
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			if curRecordCnt > 0 {
				total += curRecordCnt
			}
		}
		return true
	})

	return total, nil
}

// getMaxIntermediaryAddCount computes the sum of the maximum intermediate
// increases that this transaction would cause relative to the current
// authoritative sizes. This detects sequences that temporarily grow a list
// beyond its final size (e.g. many pushes followed by removes) which a
// net-only check would miss.
func (tx *Tx) getMaxIntermediaryAddCount() (int64, error) {
	var total int64

	// iterate btree entries (positive additions only)
	tx.pendingWrites.RangeBTree(func(bucket string, entries *sync.Map) bool {
		entries.Range(func(_, entryAny interface{}) bool {
			entry := entryAny.(*Entry)
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			if curRecordCnt > 0 {
				total += curRecordCnt
			}
			return true
		})
		return true
	})

	// iterate other ds entries
	tx.pendingWrites.RangeEntries(func(ds Ds, bucket string, entries []*Entry) bool {
		if ds == DataStructureList {
			b, err := tx.db.bm.GetBucket(DataStructureList, bucket)
			if err != nil {
				return false
			}
			bucketId := b.Id
			// simulate and capture max intermediate increase for this key slice
			maxInc, err := tx.simulateListMaxIncrease(bucketId, entries)
			if err != nil {
				return false
			}
			if maxInc > 0 {
				total += maxInc
			}
			return true
		}

		for _, entry := range entries {
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			if curRecordCnt > 0 {
				total += curRecordCnt
			}
		}
		return true
	})

	return total, nil
}

// simulateListMaxIncrease simulates the sequence of list entries like
// simulateListNetChange but returns the maximum intermediate increase in
// stored records (maxLen - initialLen) across the affected keys. This is
// used to ensure transient growth is considered for write-limit enforcement.
func (tx *Tx) simulateListMaxIncrease(bucketId BucketId, entries []*Entry) (int64, error) {
	// collect keys that will be touched
	keys := make(map[string]struct{})
	for _, e := range entries {
		var userKey string
		if e.Meta.Flag == DataLTrimFlag {
			newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
			userKey = newKey
		} else {
			dk, _ := decodeListKey(e.Key)
			userKey = string(dk)
		}
		keys[userKey] = struct{}{}
	}

	// build initial state
	lists := make(map[string]int)
	if al := tx.db.Index.getAtomicList(bucketId); al != nil {
		for k := range keys {
			if al.IsExpire(k) {
				lists[k] = 0
				continue
			}
			if bt, exists := al.GetItems(k); exists {
				lists[k] = bt.Count()
			} else {
				lists[k] = 0
			}
		}
	} else if l, ok := tx.db.Index.list.exist(bucketId); ok {
		for k := range keys {
			if l.IsExpire(k) {
				lists[k] = 0
				continue
			}
			if bt, exists := l.Items[k]; exists {
				lists[k] = bt.Count()
			} else {
				lists[k] = 0
			}
		}
	} else {
		for k := range keys {
			lists[k] = 0
		}
	}

	// track current lengths and maxima per key
	curr := make(map[string]int)
	maxSeen := make(map[string]int)
	for k, v := range lists {
		curr[k] = v
		maxSeen[k] = v
	}

	// apply entries in order and update maxima
	for _, e := range entries {
		var userKeyBytes []byte
		if e.Meta.Flag == DataLTrimFlag {
			newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
			userKeyBytes = []byte(newKey)
		} else {
			userKeyBytes, _ = decodeListKey(e.Key)
		}
		k := string(userKeyBytes)

		switch e.Meta.Flag {
		case DataLPushFlag:
			curr[k] = curr[k] + 1
		case DataRPushFlag:
			curr[k] = curr[k] + 1
		case DataLPopFlag, DataRPopFlag:
			if curr[k] > 0 {
				curr[k] = curr[k] - 1
			}
		case DataLRemByIndex:
			idxs, _ := UnmarshalInts(e.Value)
			// conservative: assume all provided indexes exist up to current length
			// clamp to current length
			toRemove := 0
			for _, idx := range idxs {
				if idx >= 0 && idx < curr[k] {
					toRemove++
				}
			}
			curr[k] -= toRemove
			if curr[k] < 0 {
				curr[k] = 0
			}
		case DataLRemFlag:
			// worst-case: remove none (so do nothing) because we care about
			// max intermediate increase; but to be conservative we won't
			// increase counts here.
		case DataLTrimFlag:
			// For trim, compute resulting length and set curr accordingly
			newKey, start := splitStringIntStr(string(e.Key), SeparatorForListKey)
			if newKey != k {
				break
			}
			end, _ := strconv2.StrToInt(string(e.Value))
			size := curr[k]
			if size == 0 {
				curr[k] = 0
				break
			}
			s, en := start, end
			if s < 0 {
				s = size + s
			}
			if en < 0 {
				en = size + en
			}
			if s < 0 {
				s = 0
			}
			if en >= size {
				en = size - 1
			}
			if s > en {
				curr[k] = 0
			} else {
				curr[k] = en - s + 1
			}
		case DataExpireListFlag:
			curr[k] = 0
		case DataDeleteFlag:
			curr[k] = 0
		}

		if curr[k] > maxSeen[k] {
			maxSeen[k] = curr[k]
		}
	}

	var totalInc int64
	for k := range maxSeen {
		inc := maxSeen[k] - lists[k]
		if inc > 0 {
			totalInc += int64(inc)
		}
	}
	return totalInc, nil
}

// getBucketCurrentRecordCount computes the current number of stored records in the
// provided bucket id across supported data structures. It is used for per-bucket
// final-net limit checks.
func (tx *Tx) getBucketCurrentRecordCount(bid BucketId) int64 {
	// Under allocator-only policy do not consult authoritative indexes.
	return 0
}

// getAuthoritativeRecordCount computes the total number of stored records
// across all buckets and data structures by iterating the in-memory indexes.
// This is used at Commit time to avoid relying on a possibly stale cached
// tx.db.RecordCount when enforcing MaxWriteRecordCount.
// getAuthoritativeRecordCount removed: allocator-only policy means we must
// avoid computing or relying on a global authoritative stored-records total.

func (tx *Tx) getListHeadTailSeq(bucketId BucketId, key string) *HeadTailSeq {
	res := HeadTailSeq{Head: initialListSeq, Tail: initialListSeq + 1}

	// 首先尝试从索引中获取已存在的序列号
	if _, ok := tx.db.Index.list.idx[bucketId]; ok {
		if seq, ok := tx.db.Index.list.idx[bucketId].Seq[key]; ok {
			res = *seq
			return &res
		}

		// 如果索引中没有序列号，但存在列表项，则从现有项推断序列号
		if l, ok := tx.db.Index.list.idx[bucketId]; ok {
			if items, ok := l.Items[key]; ok && items.Count() > 0 {
				// 获取现有列表中的最小和最大序列号
				allItems := items.AllItems()
				if len(allItems) > 0 {
					minSeq := ConvertBigEndianBytesToUint64(allItems[0].key)
					maxSeq := ConvertBigEndianBytesToUint64(allItems[len(allItems)-1].key)
					res = HeadTailSeq{Head: minSeq - 1, Tail: maxSeq + 1}

					// 更新索引中的序列号
					l.Seq[key] = &res
				}
			}
		}
	}

	return &res
}

func (tx *Tx) getListEntryNewAddRecordCount(bucketId BucketId, entry *Entry) (int64, error) {
	if entry.Meta.Flag == DataExpireListFlag {
		return 0, nil
	}
	// Conservative, index-free estimate for list entry deltas.
	// Count pushes as new records; treat removals as zero to avoid
	// relying on authoritative index state for enforcement.
	switch entry.Meta.Flag {
	case DataLPushFlag, DataRPushFlag:
		return 1, nil
	default:
		return 0, nil
	}
}

func (tx *Tx) getKvEntryNewAddRecordCount(bucketId BucketId, entry *Entry) (int64, error) {
	// Conservative index-free estimate for KV/btree entries.
	// Treat sets as potential new records; deletions return 0.
	if entry.Meta.Flag == DataSetFlag {
		return 1, nil
	}
	return 0, nil
}

func (tx *Tx) getSetEntryNewAddRecordCount(bucketId BucketId, entry *Entry) (int64, error) {
	// Conservative index-free estimate for Set entries: additions count as 1.
	if entry.Meta.Flag == DataSetFlag {
		return 1, nil
	}
	return 0, nil
}

func (tx *Tx) getSortedSetEntryNewAddRecordCount(bucketId BucketId, entry *Entry) (int64, error) {
	// Conservative index-free estimate for sorted set entries: treat ZAdd as 1.
	if entry.Meta.Flag == DataZAddFlag {
		return 1, nil
	}
	return 0, nil
}

func (tx *Tx) keyExistsInSortedSet(bucketId BucketId, key, value string) bool {
	if _, exist := tx.db.Index.sortedSet.exist(bucketId); !exist {
		return false
	}
	newKey := key
	if strings.Contains(key, SeparatorForZSetKey) {
		newKey, _ = splitStringFloat64Str(key, SeparatorForZSetKey)
	}
	exists, _ := tx.db.Index.sortedSet.idx[bucketId].ZExist(newKey, []byte(value))
	return exists
}

func (tx *Tx) getEntryNewAddRecordCount(entry *Entry) (int64, error) {
	var res int64
	var err error

	bucket, err := tx.db.bm.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return 0, err
	}
	bucketId := bucket.Id

	if entry.Meta.Ds == DataStructureBTree {
		res, err = tx.getKvEntryNewAddRecordCount(bucketId, entry)
	}

	if entry.Meta.Ds == DataStructureList {
		res, err = tx.getListEntryNewAddRecordCount(bucketId, entry)
	}

	if entry.Meta.Ds == DataStructureSet {
		res, err = tx.getSetEntryNewAddRecordCount(bucketId, entry)
	}

	if entry.Meta.Ds == DataStructureSortedSet {
		res, err = tx.getSortedSetEntryNewAddRecordCount(bucketId, entry)
	}

	return res, err
}

func (tx *Tx) allocCommitBuffer() *bytes.Buffer {
	var buff *bytes.Buffer

	if tx.size < tx.db.opt.CommitBufferSize {
		buff = tx.db.commitBuffer
	} else {
		buff = new(bytes.Buffer)
		// avoid grow
		buff.Grow(int(tx.size))
	}

	return buff
}

// rotateActiveFile rotates log file when active file is not enough space to store the entry.
func (tx *Tx) rotateActiveFile() error {
	var err error
	tx.db.MaxFileID++

	if !tx.db.opt.SyncEnable && tx.db.opt.RWMode == MMap {
		if err := tx.db.ActiveFile.rwManager.Sync(); err != nil {
			return err
		}
	}

	if ioDebug {
		log.Printf("tx.rotateActiveFile: releasing active file fid=%d path=%s", tx.db.ActiveFile.fileID, tx.db.ActiveFile.path)
	}
	if err := tx.db.ActiveFile.rwManager.Release(); err != nil {
		return err
	}

	// reset ActiveFile
	path := getDataPath(tx.db.MaxFileID, tx.db.opt.Dir)
	tx.db.ActiveFile, err = tx.db.fm.getDataFile(path, tx.db.opt.SegmentSize)
	if err != nil {
		return err
	}

	tx.db.ActiveFile.fileID = tx.db.MaxFileID
	return nil
}

// writeData reserves space in the active file and writes data at the
// reserved offset. It returns the starting offset of the write and the
// number of bytes written.
func (tx *Tx) writeData(data []byte) (off int64, n int, err error) {
	if len(data) == 0 {
		return 0, 0, nil
	}

	l := len(data)

	// Try to reserve space atomically. If reservation fails due to segment
	// size, let caller handle rotation and retry.
	offset, ok := tx.db.ActiveFile.Reserve(int64(l), tx.db.opt.SegmentSize)
	if !ok {
		if ioDebug {
			log.Printf("tx.writeData: Reserve failed for len=%d ActiveFile.ActualSize=%d SegmentSize=%d", l, tx.db.ActiveFile.ActualSize, tx.db.opt.SegmentSize)
		}
		return 0, 0, errors.New("not enough file space")
	}

	if n, err = tx.db.ActiveFile.WriteAt(data, offset); err != nil {
		if ioDebug {
			log.Printf("tx.writeData: WriteAt failed offset=%d len=%d err=%v", offset, l, err)
		}
		return 0, n, err
	}

	if tx.db.opt.SyncEnable {
		if err := tx.db.ActiveFile.rwManager.Sync(); err != nil {
			return offset, n, err
		}
	}

	return offset, n, nil
}

// Rollback closes the transaction.
func (tx *Tx) Rollback() error {
	if tx.db == nil {
		tx.setStatusClosed()
		return ErrDBClosed
	}
	if tx.isCommitting() {
		return ErrCannotRollbackACommittingTx
	}

	if tx.isClosed() {
		return ErrCannotRollbackAClosedTx
	}

	tx.setStatusClosed()
	tx.unlock()

	tx.db = nil
	tx.pendingWrites = nil

	return nil
}

// lock locks the database based on the transaction type.
func (tx *Tx) lock() {
	if tx.writable {
		tx.db.mu.Lock()
	} else {
		tx.db.mu.RLock()
	}
}

// unlock unlocks the database based on the transaction type.
func (tx *Tx) unlock() {
	if tx.writable {
		tx.db.mu.Unlock()
	} else {
		tx.db.mu.RUnlock()
	}
}

func (tx *Tx) handleErr(err error) {
	if tx.db.opt.ErrorHandler != nil {
		tx.db.opt.ErrorHandler.HandleError(err)
	}
}

func (tx *Tx) checkTxIsClosed() error {
	if tx.db == nil {
		return ErrTxClosed
	}
	return nil
}

// submitEntry is a thin wrapper that adds an entry to the transaction's pending list.
// This existed previously but was accidentally removed during manual edits.
func (tx *Tx) submitEntry(ds Ds, bucket string, e *Entry) {
	if tx.pendingWrites == nil {
		tx.pendingWrites = newPendingEntriesList()
	}
	tx.pendingWrites.submitEntry(ds, bucket, e)
}

// put sets the value for a key in the bucket.
// Returns an error if tx is closed, if performing a write operation on a read-only transaction, if the key is empty.
func (tx *Tx) put(bucket string, key, value []byte, ttl uint32, flag uint16, timestamp uint64, ds uint16) error {
	if err := tx.checkTxIsClosed(); err != nil {
		return err
	}
	if tx.db != nil && tx.db.opt.CRDTDebugLogs {
		log.Printf("tx %d: put bucket=%s key=%s ds=%d writable=%v", tx.id, bucket, string(key), ds, tx.writable)
	}

	bucketStatus := tx.getBucketStatus(DataStructureBTree, bucket)
	if bucketStatus == BucketStatusDeleted {
		return ErrBucketNotFound
	}

	if !tx.db.bm.ExistBucket(ds, bucket) {
		if tx.db != nil && tx.db.opt.CRDTDebugLogs {
			log.Printf("tx %d: bucket %s not exist (ds=%d)", tx.id, bucket, ds)
		}
		return ErrorBucketNotExist
	}

	if !tx.writable {
		return ErrTxNotWritable
	}

	bucketId, err := tx.db.bm.GetBucketID(ds, bucket)
	if err != nil {
		return err
	}

	meta := NewMetaData().WithTimeStamp(timestamp).WithKeySize(uint32(len(key))).WithValueSize(uint32(len(value))).WithFlag(flag).
		WithTTL(ttl).WithStatus(UnCommitted).WithDs(ds).WithTxID(tx.id).WithBucketId(bucketId)

	e := NewEntry().WithKey(key).WithMeta(meta).WithValue(value)

	err = e.valid()
	if err != nil {
		return err
	}
	tx.submitEntry(ds, bucket, e)
	tx.size += e.Size()

	return nil
}

func (tx *Tx) putDeleteLog(bucketId BucketId, key, value []byte, ttl uint32, flag uint16, timestamp uint64, ds uint16) {
	bucket, err := tx.db.bm.GetBucketById(bucketId)
	if err != nil {
		return
	}
	meta := NewMetaData().WithTimeStamp(timestamp).WithKeySize(uint32(len(key))).WithValueSize(uint32(len(value))).WithFlag(flag).
		WithTTL(ttl).WithStatus(UnCommitted).WithDs(ds).WithTxID(tx.id).WithBucketId(bucket.Id)

	e := NewEntry().WithKey(key).WithMeta(meta).WithValue(value)
	tx.submitEntry(ds, bucket.Name, e)
	tx.size += e.Size()
}

// setStatusCommitting will change the tx status to txStatusCommitting
func (tx *Tx) setStatusCommitting() {
	status := txStatusCommitting
	tx.status.Store(status)
}

// setStatusClosed will change the tx status to txStatusClosed
func (tx *Tx) setStatusClosed() {
	status := txStatusClosed
	tx.status.Store(status)
}

// setStatusRunning will change the tx status to txStatusRunning
func (tx *Tx) setStatusRunning() {
	status := txStatusRunning
	tx.status.Store(status)
}

// isRunning will check if the tx status is txStatusRunning
func (tx *Tx) isRunning() bool {
	status := tx.status.Load().(int)
	return status == txStatusRunning
}

// isCommitting will check if the tx status is txStatusCommitting
func (tx *Tx) isCommitting() bool {
	status := tx.status.Load().(int)
	return status == txStatusCommitting
}

// isClosed will check if the tx status is txStatusClosed
func (tx *Tx) isClosed() bool {
	status := tx.status.Load().(int)
	return status == txStatusClosed
}

func (tx *Tx) buildIdxes(records []*Record, entries []*Entry) error {
	for i, entry := range entries {
		meta := entry.Meta
		var err error
		switch meta.Ds {
		case DataStructureBTree:
			err = tx.db.buildBTreeIdx(records[i], entry)
		case DataStructureList:
			err = tx.db.buildListIdx(records[i], entry)
		case DataStructureSet:
			err = tx.db.buildSetIdx(records[i], entry)
		case DataStructureSortedSet:
			err = tx.db.buildSortedSetIdx(records[i], entry)
		}

		if err != nil {
			return err
		}

		tx.db.KeyCount++
	}
	return nil
}

func (tx *Tx) putBucket(b *Bucket) error {
	if _, exist := tx.pendingBucketList[b.Ds]; !exist {
		tx.pendingBucketList[b.Ds] = map[BucketName]*Bucket{}
	}
	bucketInDs := tx.pendingBucketList[b.Ds]
	bucketInDs[b.Name] = b
	return nil
}

func (tx *Tx) SubmitBucket() error {
	bucketReqs := make([]*bucketSubmitRequest, 0)
	for ds, mapper := range tx.pendingBucketList {
		for name, bucket := range mapper {
			req := &bucketSubmitRequest{
				ds:     ds,
				name:   name,
				bucket: bucket,
			}
			bucketReqs = append(bucketReqs, req)
		}
	}
	return tx.db.bm.SubmitPendingBucketChange(bucketReqs)
}

// buildBucketInIndex build indexes on creation and deletion of buckets
func (tx *Tx) buildBucketInIndex() error {
	for _, mapper := range tx.pendingBucketList {
		for _, bucket := range mapper {
			if bucket.Meta.Op == BucketInsertOperation {
				switch bucket.Ds {
				case DataStructureBTree:
					tx.db.Index.bTree.getWithDefault(bucket.Id)
				case DataStructureList:
					tx.db.Index.list.getWithDefault(bucket.Id)
				case DataStructureSet:
					tx.db.Index.set.getWithDefault(bucket.Id)
				case DataStructureSortedSet:
					tx.db.Index.sortedSet.getWithDefault(bucket.Id, tx.db)
				default:
					return ErrDataStructureNotSupported
				}
			} else if bucket.Meta.Op == BucketDeleteOperation {
				switch bucket.Ds {
				case DataStructureBTree:
					tx.db.Index.bTree.delete(bucket.Id)
				case DataStructureList:
					tx.db.Index.list.delete(bucket.Id)
				case DataStructureSet:
					tx.db.Index.set.delete(bucket.Id)
				case DataStructureSortedSet:
					tx.db.Index.sortedSet.delete(bucket.Id)
				default:
					return ErrDataStructureNotSupported
				}
			}
		}
	}
	return nil
}

func (tx *Tx) getChangeCountInEntriesChanges() (int64, error) {
	// preserve original function by delegating to new helper without per-bucket collection
	return tx.getChangeCountInEntriesChangesWithPerBucket(nil)
}

// getChangeCountInEntriesChangesWithPerBucket computes the net change from entry-level pending writes.
// If perBucket is non-nil, it will be filled with per-bucket deltas (BucketId -> delta).
func (tx *Tx) getChangeCountInEntriesChangesWithPerBucket(perBucket map[BucketId]int64) (int64, error) {
	var res int64

	// iterate btree entries
	tx.pendingWrites.RangeBTree(func(bucket string, entries *sync.Map) bool {
		entries.Range(func(_, entryAny interface{}) bool {
			entry := entryAny.(*Entry)
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				// stop iteration
				return false
			}
			res += curRecordCnt
			if perBucket != nil {
				b, berr := tx.db.bm.GetBucket(DataStructureBTree, bucket)
				if berr == nil {
					perBucket[b.Id] += curRecordCnt
				}
			}
			return true
		})
		return true
	})

	// iterate other ds entries
	tx.pendingWrites.RangeEntries(func(ds Ds, bucket string, entries []*Entry) bool {
		// For lists we need to account for multiple pending operations that
		// affect the same key inside a single transaction. Simulate the
		// resulting list length change for the entries slice to compute the
		// net added record count correctly.
		if ds == DataStructureList {
			// resolve bucket id
			b, err := tx.db.bm.GetBucket(DataStructureList, bucket)
			if err != nil {
				return false
			}
			bucketId := b.Id
			delta, err := tx.simulateListNetChange(bucketId, entries)
			if err != nil {
				return false
			}
			res += delta
			if perBucket != nil {
				perBucket[bucketId] += delta
			}
			return true
		}

		for _, entry := range entries {
			curRecordCnt, err := tx.getEntryNewAddRecordCount(entry)
			if err != nil {
				return false
			}
			res += curRecordCnt
			if perBucket != nil {
				// resolve bucket id from entry meta
				bkt, berr := tx.db.bm.GetBucketById(entry.Meta.BucketId)
				if berr == nil && bkt != nil {
					perBucket[bkt.Id] += curRecordCnt
				}
			}
		}
		return true
	})

	return res, nil
}

// simulateListNetChange applies the sequence of pending list entries to an
// in-memory snapshot of the current concrete list for the given bucket and
// returns the net change in stored records (finalLen - initialLen). This
// allows complex sequences of pushes/pops/removes/trims in the same
// transaction to be accounted for accurately.
func (tx *Tx) simulateListNetChange(bucketId BucketId, entries []*Entry) (int64, error) {
	// collect keys that will be touched (normalize user key for each entry)
	keys := make(map[string]struct{})
	for _, e := range entries {
		var userKey string
		if e.Meta.Flag == DataLTrimFlag {
			newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
			userKey = newKey
		} else {
			dk, _ := decodeListKey(e.Key)
			userKey = string(dk)
		}
		keys[userKey] = struct{}{}
	}

	// build initial state for each key
	// Prefer the atomic snapshot when available because recent changes
	// apply mutations directly to AtomicList (COW). Using the atomic view
	// here ensures the simulator sees the same authoritative baseline as
	// commit-time checks. If no atomic snapshot exists, fall back to the
	// concrete List. If neither exists, treat keys as empty.
	lists := make(map[string][]string)
	if al := tx.db.Index.getAtomicList(bucketId); al != nil {
		for k := range keys {
			if al.IsExpire(k) {
				lists[k] = []string{}
				continue
			}
			if bt, exists := al.GetItems(k); exists {
				allItems := bt.All()
				vals := make([]string, 0, len(allItems))
				for _, it := range allItems {
					v, err := tx.db.getValueByRecord(it)
					if err != nil {
						return 0, err
					}
					vals = append(vals, string(v))
				}
				lists[k] = vals
			} else {
				lists[k] = []string{}
			}
		}
	} else if l, ok := tx.db.Index.list.exist(bucketId); ok {
		for k := range keys {
			if l.IsExpire(k) {
				lists[k] = []string{}
				continue
			}
			if bt, exists := l.Items[k]; exists {
				allItems := bt.All()
				vals := make([]string, 0, len(allItems))
				for _, it := range allItems {
					v, err := tx.db.getValueByRecord(it)
					if err != nil {
						return 0, err
					}
					vals = append(vals, string(v))
				}
				lists[k] = vals
			} else {
				lists[k] = []string{}
			}
		}
	} else {
		// no list exists for this bucket: everything starts empty
		for k := range keys {
			lists[k] = []string{}
		}
	}

	// record initial per-key lengths and total
	initialPerKey := make(map[string]int)
	var initial int64
	for k, v := range lists {
		initialPerKey[k] = len(v)
		initial += int64(len(v))
	}

	// diagnostic: allocator-based capacity snapshot (useful for correlating
	// simulated deltas with current available slots). This avoids consulting
	// authoritative index totals which are no longer part of capacity checks.
	if tx.db != nil && tx.db.slotAllocator != nil && (tx.db.opt.CRDTDebugLogs || tx.db.opt.DebugLogs) {
		avail := tx.db.slotAllocator.Available()
		log.Printf("simulateListNetChange DIAG-ALLOC: bucket=%d keys=%v allocator_available=%d", bucketId, keys, avail)
	}

	// build per-key op sequences and detailed entry descriptions for diagnostics
	opsPerKey := make(map[string][]string)
	opsDetailPerKey := make(map[string][]string)

	// apply entries in order
	for _, e := range entries {
		var userKeyBytes []byte
		if e.Meta.Flag == DataLTrimFlag {
			newKey, _ := splitStringIntStr(string(e.Key), SeparatorForListKey)
			userKeyBytes = []byte(newKey)
		} else {
			userKeyBytes, _ = decodeListKey(e.Key)
		}
		k := string(userKeyBytes)
		vals := lists[k]
		// record operation for diagnostics
		var opDesc string
		switch e.Meta.Flag {
		case DataLPushFlag:
			opDesc = "LPush"
		case DataRPushFlag:
			opDesc = "RPush"
		case DataLPopFlag:
			opDesc = "LPop"
		case DataRPopFlag:
			opDesc = "RPop"
		case DataLRemByIndex:
			opDesc = "LRemByIndex"
		case DataLRemFlag:
			opDesc = "LRem"
		case DataLTrimFlag:
			opDesc = "LTrim"
		case DataExpireListFlag:
			opDesc = "Expire"
		case DataDeleteFlag:
			opDesc = "Delete"
		default:
			opDesc = fmt.Sprintf("Op(%d)", e.Meta.Flag)
		}
		opsPerKey[k] = append(opsPerKey[k], opDesc)
		// build a more detailed entry descriptor
		var entryDesc string
		switch e.Meta.Flag {
		case DataLPushFlag, DataRPushFlag:
			entryDesc = fmt.Sprintf("%s val=%s", opDesc, string(e.Value))
		case DataLPopFlag, DataRPopFlag:
			entryDesc = opDesc
		case DataLRemByIndex:
			idxs, _ := UnmarshalInts(e.Value)
			entryDesc = fmt.Sprintf("%s idxs=%v", opDesc, idxs)
		case DataLRemFlag:
			c, v := splitIntStringStr(string(e.Value), SeparatorForListKey)
			entryDesc = fmt.Sprintf("%s count=%d val=%s", opDesc, c, v)
		case DataLTrimFlag:
			newKey, start := splitStringIntStr(string(e.Key), SeparatorForListKey)
			end, _ := strconv2.StrToInt(string(e.Value))
			entryDesc = fmt.Sprintf("%s key=%s start=%d end=%d", opDesc, newKey, start, end)
		case DataExpireListFlag:
			entryDesc = opDesc
		case DataDeleteFlag:
			entryDesc = opDesc
		default:
			entryDesc = fmt.Sprintf("%s raw=%x", opDesc, e.Value)
		}
		opsDetailPerKey[k] = append(opsDetailPerKey[k], entryDesc)

		// apply operation
		switch e.Meta.Flag {
		case DataLPushFlag:
			// prepend
			vals = append([]string{string(e.Value)}, vals...)
		case DataRPushFlag:
			// append
			vals = append(vals, string(e.Value))
		case DataLPopFlag:
			if len(vals) > 0 {
				vals = vals[1:]
			}
		case DataRPopFlag:
			if len(vals) > 0 {
				vals = vals[:len(vals)-1]
			}
		case DataLRemByIndex:
			indexes, _ := UnmarshalInts(e.Value)
			if len(indexes) == 0 {
				// nothing to remove
				break
			}
			// build set of valid indexes relative to current length
			valid := make(map[int]struct{})
			for _, idx := range indexes {
				if idx >= 0 && idx < len(vals) {
					valid[idx] = struct{}{}
				}
			}
			if len(valid) > 0 {
				newVals := make([]string, 0, len(vals)-len(valid))
				for i := 0; i < len(vals); i++ {
					if _, ok := valid[i]; ok {
						continue
					}
					newVals = append(newVals, vals[i])
				}
				vals = newVals
			}
		case DataLRemFlag:
			count, newValue := splitIntStringStr(string(e.Value), SeparatorForListKey)
			if count == 0 {
				// remove all matching
				filtered := vals[:0]
				for _, vv := range vals {
					if vv != newValue {
						filtered = append(filtered, vv)
					}
				}
				vals = filtered
			} else if count > 0 {
				// remove up to count from head
				removed := 0
				filtered := make([]string, 0, len(vals))
				for _, vv := range vals {
					if removed < count && vv == newValue {
						removed++
						continue
					}
					filtered = append(filtered, vv)
				}
				vals = filtered
			} else {
				// count < 0 remove up to -count from tail
				toRemove := -count
				// mark indexes to remove starting from tail
				removeIdx := make(map[int]struct{})
				removed := 0
				for i := len(vals) - 1; i >= 0 && removed < toRemove; i-- {
					if vals[i] == newValue {
						removeIdx[i] = struct{}{}
						removed++
					}
				}
				if len(removeIdx) > 0 {
					newVals := make([]string, 0, len(vals)-len(removeIdx))
					for i := 0; i < len(vals); i++ {
						if _, ok := removeIdx[i]; ok {
							continue
						}
						newVals = append(newVals, vals[i])
					}
					vals = newVals
				}
			}
		case DataLTrimFlag:
			newKey, start := splitStringIntStr(string(e.Key), SeparatorForListKey)
			if newKey != k {
				// this entry targets a different key (encoded into Key), skip
				break
			}
			end, _ := strconv2.StrToInt(string(e.Value))
			size := len(vals)
			if size == 0 {
				vals = []string{}
				break
			}
			s, en := start, end
			if s < 0 {
				s = size + s
			}
			if en < 0 {
				en = size + en
			}
			if s < 0 {
				s = 0
			}
			if en >= size {
				en = size - 1
			}
			if s > en {
				vals = []string{}
			} else {
				newVals := make([]string, 0, en-s+1)
				for i := s; i <= en && i < len(vals); i++ {
					newVals = append(newVals, vals[i])
				}
				vals = newVals
			}
		case DataExpireListFlag:
			// TTL bookkeeping, no change to item count
		case DataDeleteFlag:
			// mark entire list as deleted
			vals = []string{}
		}

		lists[k] = vals

		// per-entry STEP logging removed to reduce noise; keep SUMMARY and DIAG logs
	}
	var final int64
	perKeyDeltas := make(map[string]int)
	for k, v := range lists {
		final += int64(len(v))
		perKeyDeltas[k] = len(v) - initialPerKey[k]
	}

	// compact summary (temporarily unconditional for debugging)
	for k, d := range perKeyDeltas {
		if d != 0 {
			// include detailed entry descriptors for hot keys
			details := opsDetailPerKey[k]
			log.Printf("simulateListNetChange SUMMARY: bucket=%d key=%s delta=%d init=%d final=%d ops=%v details=%v", bucketId, k, d, initialPerKey[k], len(lists[k]), opsPerKey[k], details)
		}
	}

	return final - initial, nil
}

func (tx *Tx) getChangeCountInBucketChanges() int64 {
	var res int64
	f := func(bucket *Bucket) error {
		bucketId := bucket.Id
		if bucket.Meta.Op == BucketDeleteOperation {
			// Use authoritative per-bucket counting (prefer atomic snapshots) so
			// deletion delta matches the same view used by simulateListNetChange and
			// getBucketCurrentRecordCount.
			res -= tx.getBucketCurrentRecordCount(bucketId)
		}
		return nil
	}
	_ = tx.pendingBucketList.rangeBucket(f)
	return res
}

func (tx *Tx) getBucketStatus(ds Ds, name BucketName) BucketStatus {
	if len(tx.pendingBucketList) > 0 {
		if bucketInDs, exist := tx.pendingBucketList[ds]; exist {
			if bucket, exist := bucketInDs[name]; exist {
				switch bucket.Meta.Op {
				case BucketInsertOperation:
					return BucketStatusNew
				case BucketDeleteOperation:
					return BucketStatusDeleted
				case BucketUpdateOperation:
					return BucketStatusUpdated
				}
			}
		}
	}
	if tx.db.bm.ExistBucket(ds, name) {
		return BucketStatusExistAlready
	}
	return BucketStatusUnknown
}

// findEntryStatus finds the latest status for the certain Entry in Tx
func (tx *Tx) findEntryAndItsStatus(ds Ds, bucket BucketName, key string) (EntryStatus, *Entry) {
	if tx.pendingWrites.Size() == 0 {
		return NotFoundEntry, nil
	}

	// Only DataStructureBTree uses entriesInBTree layout
	if ds != DataStructureBTree {
		return NotFoundEntry, nil
	}

	val, ok := tx.pendingWrites.entriesInBTree.Load(string(bucket))
	if !ok {
		return NotFoundEntry, nil
	}

	entriesMap := val.(*sync.Map)
	entryVal, ok := entriesMap.Load(key)
	if !ok {
		return NotFoundEntry, nil
	}
	entry := entryVal.(*Entry)
	switch entry.Meta.Flag {
	case DataDeleteFlag:
		// Return the entry even for delete flags so callers can observe the
		// deletion metadata (e.g., txid/ttl) while making decisions.
		return EntryDeleted, entry
	default:
		return EntryUpdated, entry
	}
}
