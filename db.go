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
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"hash/crc32"
	"strconv"

	"bmdb/crdt"

	"github.com/RoaringBitmap/roaring"
	"github.com/gofrs/flock"
	"github.com/xujiajun/utils/filesystem"
	"github.com/xujiajun/utils/strconv2"
)

var ErrNoFulltextIndex = errors.New("no fulltext indexing")

// ScanNoLimit represents the data scan no limit flag
const ScanNoLimit int = -1
const KvWriteChCapacity = 1000
const FLockName = "bmdb-flock"

type (
	// DB represents a collection of buckets that persist on disk.
	DB struct {
		opt              Options // the database options
		Index            *index
		ActiveFile       *DataFile
		MaxFileID        int64
		mu               sync.RWMutex
		KeyCount         int // total key number ,include expired, deleted, repeated.
		closed           bool
		isMerging        bool
		fm               *fileManager
		flock            *flock.Flock
		commitBuffer     *bytes.Buffer
		mergeStartCh     chan struct{}
		mergeEndCh       chan error
		mergeWorkCloseCh chan struct{}
		writeCh          chan *request
		tm               *ttlManager
		// RecordCount removed: allocator is the single source of truth for
		// capacity. Persistent/stored counters are no longer maintained.
		bm                      *BucketManager
		hintKeyAndRAMIdxModeLru *LRUCache // lru cache for HintKeyAndRAMIdxMode
		// per-bucket locks to reduce contention on global db.mu for index updates
		bucketLocks sync.Map // map[BucketId]*sync.RWMutex
		// CRDT support
		crdtLog     *crdt.Log
		crdtManager *crdt.Manager
		// datafile embedded CRDT ops collected during parseDataFiles for replay
		datafileCrdtOps []crdt.Op
		// recent authoritative snapshots removed
		// reservation bookkeeping was removed in favor of an in-process
		// deterministic allocator (`slotAllocator`). Legacy durable
		// reservation ops are no longer relied upon for allocation.
		// in-process deterministic slot allocator (nil if MaxWriteRecordCount <= 0)
		slotAllocator *SlotAllocator
		// advisory counters removed; allocator-only policy in effect.
	}
)

// open returns a newly initialized DB object.
func open(opt Options) (*DB, error) {
	db := &DB{
		MaxFileID:               0,
		opt:                     opt,
		KeyCount:                0,
		closed:                  false,
		Index:                   newIndex(),
		fm:                      newFileManager(opt.RWMode, opt.MaxFdNumsInCache, opt.CleanFdsCacheThreshold, opt.SegmentSize),
		mergeStartCh:            make(chan struct{}),
		mergeEndCh:              make(chan error),
		mergeWorkCloseCh:        make(chan struct{}),
		writeCh:                 make(chan *request, KvWriteChCapacity),
		tm:                      newTTLManager(opt.ExpiredDeleteType),
		hintKeyAndRAMIdxModeLru: NewLruCache(opt.HintKeyAndRAMIdxCacheSize),
	}

	db.commitBuffer = createNewBufferWithSize(int(db.opt.CommitBufferSize))

	// Start ttl manager immediately so any timers added while rebuilding
	// indexes (during parseDataFiles/buildIdxes) are active and can fire.
	// This prevents expiry callbacks from being missed during DB open.
	go db.tm.run()

	if ok := filesystem.PathIsExist(db.opt.Dir); !ok {
		if err := os.MkdirAll(db.opt.Dir, os.ModePerm); err != nil {
			return nil, err
		}
	}

	fileLock := flock.New(filepath.Join(opt.Dir, FLockName))
	if ok, err := fileLock.TryLock(); err != nil {
		return nil, err
	} else if !ok {
		return nil, ErrDirLocked
	}

	db.flock = fileLock

	if bm, err := NewBucketManager(opt.Dir); err == nil {
		db.bm = bm
	} else {
		return nil, err
	}

	if err := db.rebuildBucketManager(); err != nil {
		return nil, fmt.Errorf("db.rebuildBucketManager err:%s", err)
	}

	if err := db.buildIndexes(); err != nil {
		return nil, fmt.Errorf("db.buildIndexes error: %s", err)
	}

	// Initialize CRDT subsystem unconditionally. The old `EnableCRDT` option
	// is deprecated; CRDT structures (log + manager) are created whenever the
	// DB is opened so that multi-process/oplog-based behavior is always
	// available.
	crdtDir := opt.CRDTDir
	if crdtDir == "" {
		crdtDir = filepath.Join(opt.Dir, "crdt")
	}
	if err := os.MkdirAll(crdtDir, 0o755); err != nil {
		return nil, err
	}
	l, err := crdt.OpenLog(crdtDir, "op.log")
	if err != nil {
		return nil, err
	}
	db.crdtLog = l
	db.crdtManager = crdt.NewManager()
	// set crdt package debug flag according to options
	crdt.Debug = opt.CRDTDebugLogs

	// Replay embedded CRDT ops collected during parseDataFiles first (if any).
	var replayApplied int64
	var replaySkipped int64

	if len(db.datafileCrdtOps) > 0 {
		if opt.DebugLogs || opt.CRDTDebugLogs {
			log.Printf("crdt: replaying %d embedded ops from datafiles", len(db.datafileCrdtOps))
		}
		for _, op := range db.datafileCrdtOps {
			// Similar mapping logic as before: op.Key may include prefixes.
			var bidInt int
			var inner string
			parsedBid := 0
			if strings.HasPrefix(op.Key, "B") {
				if idx := strings.IndexByte(op.Key, '|'); idx >= 0 {
					idStr := op.Key[1:idx]
					rest := op.Key[idx+1:]
					if id, err := strconv.Atoi(idStr); err == nil {
						parsedBid = id
						inner = rest
					} else {
						return nil, err
					}
				} else {
					inner = op.Key
				}
			} else {
				inner = op.Key
			}
			var dsInt int
			if idx := strings.IndexByte(inner, '|'); idx >= 0 {
				dsStr := inner[:idx]
				r := inner[idx+1:]
				d, err := strconv.Atoi(dsStr)
				if err == nil {
					dsInt = d
					inner = r
				}
			}
			var bucketName, subkey string
			if idx := strings.IndexByte(inner, ':'); idx >= 0 {
				bucketName = inner[:idx]
				subkey = inner[idx+1:]
			} else {
				bucketName = inner
				subkey = ""
			}
			if id, err := strconv.Atoi(bucketName); err == nil {
				bidInt = id
			} else {
				ds := DataStructureBTree
				if dsInt != 0 {
					ds = uint16(dsInt)
				}
				if bId, err := db.bm.GetBucketID(ds, bucketName); err == nil {
					bidInt = int(bId)
				} else if parsedBid != 0 {
					bidInt = parsedBid
				} else {
					bidInt = int(crc32.ChecksumIEEE([]byte(bucketName)))
				}
			}

			if subkey != "" {
				op.Key = subkey
			} else {
				op.Key = bucketName
			}

			if op.Type == "kv:set" {
				skip := false
				if idx, ok := db.Index.bTree.exist(BucketId(bidInt)); ok {
					if rec, found := idx.Find([]byte(op.Key)); !found || rec.IsExpired() {
						skip = true
					}
				} else {
					skip = true
				}
				if skip {
					if opt.DebugLogs || opt.CRDTDebugLogs {
						log.Printf("crdt: replay skipping kv:set bucket=%d key=%s (absent/expired)", bidInt, op.Key)
					}
					replaySkipped++
					continue
				}
			}

			if opt.DebugLogs || opt.CRDTDebugLogs {
				log.Printf("crdt: replay applying embedded op type=%s key=%s bid=%d", op.Type, op.Key, bidInt)
			}
			replayApplied++
			// Legacy reservation ops are ignored by replay: the new
			// deterministic, in-process allocator (`slotAllocator`) is the
			// source of truth for commit-time capacity. We still apply other
			// CRDT ops to the manager during replay.
			if err := db.crdtManager.Apply(op, bidInt); err != nil {
				return nil, err
			}
		}
		if opt.DebugLogs || opt.CRDTDebugLogs {
			log.Printf("crdt: replay embedded summary applied=%d skipped=%d", replayApplied, replaySkipped)
		}
	} else {
		// fall back to external op.log replay for older deployments
		if err := db.crdtLog.Replay(func(op crdt.Op) error {
			var bidInt int
			var inner string
			parsedBid := 0
			if strings.HasPrefix(op.Key, "B") {
				if idx := strings.IndexByte(op.Key, '|'); idx >= 0 {
					idStr := op.Key[1:idx]
					rest := op.Key[idx+1:]
					if id, err := strconv.Atoi(idStr); err == nil {
						parsedBid = id
						inner = rest
					} else {
						return err
					}
				} else {
					inner = op.Key
				}
			} else {
				inner = op.Key
			}
			var dsInt int
			if idx := strings.IndexByte(inner, '|'); idx >= 0 {
				dsStr := inner[:idx]
				r := inner[idx+1:]
				d, err := strconv.Atoi(dsStr)
				if err == nil {
					dsInt = d
					inner = r
				}
			}
			var bucketName, subkey string
			if idx := strings.IndexByte(inner, ':'); idx >= 0 {
				bucketName = inner[:idx]
				subkey = inner[idx+1:]
			} else {
				bucketName = inner
				subkey = ""
			}
			if id, err := strconv.Atoi(bucketName); err == nil {
				bidInt = id
			} else {
				ds := DataStructureBTree
				if dsInt != 0 {
					ds = uint16(dsInt)
				}
				if bId, err := db.bm.GetBucketID(ds, bucketName); err == nil {
					bidInt = int(bId)
				} else if parsedBid != 0 {
					bidInt = parsedBid
				} else {
					bidInt = int(crc32.ChecksumIEEE([]byte(bucketName)))
				}
			}

			if subkey != "" {
				op.Key = subkey
			} else {
				op.Key = bucketName
			}

			if op.Type == "kv:set" {
				skip := false
				if idx, ok := db.Index.bTree.exist(BucketId(bidInt)); ok {
					if rec, found := idx.Find([]byte(op.Key)); !found || rec.IsExpired() {
						skip = true
					}
				} else {
					skip = true
				}
				if skip {
					if opt.DebugLogs || opt.CRDTDebugLogs {
						log.Printf("crdt: replay skipping kv:set bucket=%d key=%s (absent/expired)", bidInt, op.Key)
					}
					replaySkipped++
					return nil
				}
			}

			if opt.DebugLogs || opt.CRDTDebugLogs {
				log.Printf("crdt: replay applying op type=%s key=%s bid=%d", op.Type, op.Key, bidInt)
			}

			replayApplied++
			return db.crdtManager.Apply(op, bidInt)
		}); err != nil {
			return nil, err
		}
		if opt.DebugLogs || opt.CRDTDebugLogs {
			log.Printf("crdt: replay summary applied=%d skipped=%d", replayApplied, replaySkipped)
		}
	}

	// Periodically log CAS-retry metrics when debug logging is enabled.
	// Use CRDTSnapshotInterval (seconds) if set, otherwise default to 10s.
	logInterval := 10 * time.Second
	if opt.CRDTSnapshotInterval > 0 {
		logInterval = time.Duration(opt.CRDTSnapshotInterval) * time.Second
	}
	go func() {
		// Only run when DebugLogs or CRDTDebugLogs are enabled.
		if !opt.DebugLogs && !opt.CRDTDebugLogs {
			return
		}
		ticker := time.NewTicker(logInterval)
		defer ticker.Stop()
		for range ticker.C {
			if db.closed {
				return
			}
			// collect per-bucket metrics and log
			metrics := db.Index.ExportZSetRetryMetrics()
			for bid, m := range metrics {
				if m.Total > 0 {
					log.Printf("index: bucket=%d total CAS retries=%d", bid, m.Total)
					for k, v := range m.Metrics {
						if v > 0 {
							log.Printf("index: bucket=%d key=%s CAS retries=%d", bid, k, v)
						}
					}
				}
			}
			// Also call LogRetryMetrics on each atomic zset (prints per-key totals)
			// Useful for the in-memory view.
			d := db.Index
			for _, az := range d.atomicZSets {
				if az != nil {
					az.LogRetryMetrics()
				}
			}
		}
	}()

	go db.mergeWorker()
	go db.doWrites()

	// Initialize deterministic in-process slot allocator as the single
	// authoritative capacity manager. Create it with full capacity equal to
	// MaxWriteRecordCount then consume `db.RecordCount` tokens so that the
	// remaining available tokens equal (MaxWriteRecordCount - RecordCount).
	// This avoids keeping a separate counter and centralizes allocation state
	// in the ringbuffer allocator.
	if db.opt.MaxWriteRecordCount > 0 {
		max := db.opt.MaxWriteRecordCount
		db.slotAllocator = NewSlotAllocator(max)
		// Seed allocator by computing current stored-record count from indexes
		// but do not persist it as an authoritative counter.
		if usedCount, uerr := db.getRecordCount(); uerr == nil && usedCount > 0 {
			used := usedCount
			if used > max {
				used = max
			}
			if ok := db.slotAllocator.Acquire(used); !ok {
				return nil, fmt.Errorf("failed to initialize slot allocator: unable to reserve %d used slots", used)
			}
		}
	}

	return db, nil
}

// Open returns a newly initialized DB object with Option.
func Open(options Options, ops ...Option) (*DB, error) {
	opts := &options
	for _, do := range ops {
		do(opts)
	}
	return open(*opts)
}

// Update executes a function within a managed read/write transaction.
func (db *DB) Update(fn func(tx *Tx) error) error {
	if fn == nil {
		return ErrFn
	}

	return db.managed(true, fn)
}

// View executes a function within a managed read-only transaction.
func (db *DB) View(fn func(tx *Tx) error) error {
	if fn == nil {
		return ErrFn
	}

	return db.managed(false, fn)
}

// Backup copies the database to file directory at the given dir.
func (db *DB) Backup(dir string) error {
	return db.View(func(tx *Tx) error {
		return filesystem.CopyDir(db.opt.Dir, dir)
	})
}

// BackupTarGZ Backup copy the database to writer.
func (db *DB) BackupTarGZ(w io.Writer) error {
	return db.View(func(tx *Tx) error {
		return tarGZCompress(w, db.opt.Dir)
	})
}

// Close releases all db resources.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrDBClosed
	}

	db.closed = true

	err := db.release()
	if err != nil {
		return err
	}

	return nil
}

// release set all obj in the db instance to nil
func (db *DB) release() error {
	GCEnable := db.opt.GCWhenClose

	err := db.ActiveFile.rwManager.Release()
	if err != nil {
		return err
	}

	db.Index = nil

	db.ActiveFile = nil

	err = db.fm.close()

	if err != nil {
		return err
	}

	db.mergeWorkCloseCh <- struct{}{}

	if !db.flock.Locked() {
		return ErrDirUnlocked
	}

	err = db.flock.Unlock()
	if err != nil {
		return err
	}

	db.fm = nil

	db.tm.close()

	// Ensure CRDT log is flushed and closed if used.
	if db.crdtLog != nil {
		_ = db.crdtLog.Sync()
		_ = db.crdtLog.Close()
		db.crdtLog = nil
	}

	if GCEnable {
		runtime.GC()
	}

	return nil
}

// CrdtManager returns the CRDT manager for inspection (nil if CRDT disabled).
// This is a lightweight accessor used by integration tools/tests.
func (db *DB) CrdtManager() *crdt.Manager {
	return db.crdtManager
}

// ZSetCASRetryMetrics returns per-bucket CAS-retry metrics for atomic zsets.
// The returned map maps BucketId -> { Metrics: map[key]retryCount, Total: totalRetries }.
// This is a lightweight snapshot useful for monitoring and tests.
func (db *DB) ZSetCASRetryMetrics() map[BucketId]struct {
	Metrics map[string]int64
	Total   int64
} {
	if db == nil || db.Index == nil {
		return nil
	}
	return db.Index.ExportZSetRetryMetrics()
}

func (db *DB) getValueByRecord(record *Record) ([]byte, error) {
	if record == nil {
		return nil, ErrRecordIsNil
	}

	if record.Value != nil {
		return record.Value, nil
	}

	// firstly we find data in cache
	if db.getHintKeyAndRAMIdxCacheSize() > 0 {
		if value := db.hintKeyAndRAMIdxModeLru.Get(record); value != nil {
			return value.(*Entry).Value, nil
		}
	}

	dirPath := getDataPath(record.FileID, db.opt.Dir)
	df, err := db.fm.getDataFile(dirPath, db.opt.SegmentSize)
	if err != nil {
		return nil, err
	}
	defer func(rwManager RWManager) {
		err := rwManager.Release()
		if err != nil {
			return
		}
	}(df.rwManager)

	payloadSize := int64(len(record.Key)) + int64(record.ValueSize)
	item, err := df.ReadEntry(int(record.DataPos), payloadSize)
	if err != nil {
		return nil, fmt.Errorf("read err. pos %d, key %s, err %s", record.DataPos, record.Key, err)
	}

	// saved in cache
	if db.getHintKeyAndRAMIdxCacheSize() > 0 {
		db.hintKeyAndRAMIdxModeLru.Add(record, item)
	}

	return item.Value, nil
}

func (db *DB) commitTransaction(tx *Tx) error {
	var err error
	defer func() {
		var panicked bool
		if r := recover(); r != nil {
			// resume normal execution
			panicked = true
		}
		if panicked || err != nil {
			// log.Fatal("panicked=", panicked, ", err=", err)
			if errRollback := tx.Rollback(); errRollback != nil {
				err = errRollback
			}
		}
	}()

	// commit current tx
	tx.lock()
	tx.setStatusRunning()
	// No debug prints
	err = tx.Commit()
	if err != nil {
		return err
	}

	return err
}

func (db *DB) writeRequests(reqs []*request) error {
	var err error
	if len(reqs) == 0 {
		return nil
	}

	done := func(err error) {
		for _, r := range reqs {
			r.Err = err
			r.Wg.Done()
		}
	}

	for _, req := range reqs {
		tx := req.tx
		cerr := db.commitTransaction(tx)
		if cerr != nil {
			err = cerr
		}
	}

	done(err)
	return err
}

// MaxBatchCount returns max possible entries in batch
func (db *DB) getMaxBatchCount() int64 {
	return db.opt.MaxBatchCount
}

// MaxBatchSize returns max possible batch size
func (db *DB) getMaxBatchSize() int64 {
	return db.opt.MaxBatchSize
}

func (db *DB) getMaxWriteRecordCount() int64 {
	return db.opt.MaxWriteRecordCount
}

func (db *DB) getHintKeyAndRAMIdxCacheSize() int {
	return db.opt.HintKeyAndRAMIdxCacheSize
}

func (db *DB) doWrites() {
	pendingCh := make(chan struct{}, 1)
	writeRequests := func(reqs []*request) {
		if err := db.writeRequests(reqs); err != nil {
			log.Fatal("writeRequests fail, err=", err)
		}
		<-pendingCh
	}

	reqs := make([]*request, 0, 10)
	var r *request
	var ok bool
	for {
		r, ok = <-db.writeCh
		if !ok {
			goto closedCase
		}

		for {
			reqs = append(reqs, r)

			if len(reqs) >= 3*KvWriteChCapacity {
				pendingCh <- struct{}{} // blocking.
				goto writeCase
			}

			select {
			// Either push to pending, or continue to pick from writeCh.
			case r, ok = <-db.writeCh:
				if !ok {
					goto closedCase
				}
			case pendingCh <- struct{}{}:
				goto writeCase
			}
		}

	closedCase:
		// All the pending request are drained.
		// Don't close the writeCh, because it has be used in several places.
		for {
			select {
			case r = <-db.writeCh:
				reqs = append(reqs, r)
			default:
				pendingCh <- struct{}{} // Push to pending before doing write.
				writeRequests(reqs)
				return
			}
		}

	writeCase:
		// Execute writeRequests synchronously to ensure only one writer
		// is performing durable fsync operations at a time. Spawning a
		// goroutine here allowed multiple concurrent writers which could
		// trigger excessive parallel fsyncs and cause tests to hang.
		writeRequests(reqs)
		reqs = make([]*request, 0, 10)
	}
}

// setActiveFile sets the ActiveFile (DataFile object).
func (db *DB) setActiveFile() (err error) {
	activeFilePath := getDataPath(db.MaxFileID, db.opt.Dir)
	db.ActiveFile, err = db.fm.getDataFile(activeFilePath, db.opt.SegmentSize)
	if err != nil {
		return
	}

	db.ActiveFile.fileID = db.MaxFileID

	return nil
}

// getMaxFileIDAndFileIds returns max fileId and fileIds.
func (db *DB) getMaxFileIDAndFileIDs() (maxFileID int64, dataFileIds []int) {
	files, _ := os.ReadDir(db.opt.Dir)

	if len(files) == 0 {
		return 0, nil
	}

	for _, file := range files {
		filename := file.Name()
		fileSuffix := path.Ext(path.Base(filename))
		if fileSuffix != DataSuffix {
			continue
		}

		filename = strings.TrimSuffix(filename, DataSuffix)
		id, _ := strconv2.StrToInt(filename)
		dataFileIds = append(dataFileIds, id)
	}

	if len(dataFileIds) == 0 {
		return 0, nil
	}

	sort.Ints(dataFileIds)
	maxFileID = int64(dataFileIds[len(dataFileIds)-1])

	return
}

func (db *DB) parseDataFiles(dataFileIds []int) (err error) {
	var (
		off      int64
		f        *fileRecovery
		fID      int64
		dataInTx dataInTx
	)

	parseDataInTx := func() error {
		for _, entry := range dataInTx.es {
			// if this bucket is not existed in bucket manager right now
			// its because it already deleted in the feature WAL log.
			// so we can just ignore here.
			bucketId := entry.Meta.BucketId
			if _, err := db.bm.GetBucketById(bucketId); errors.Is(err, ErrBucketNotExist) {
				continue
			}

			// If this is an embedded CRDT op record, extract and save the op for
			// later replay once the CRDT manager exists. These entries are not
			// indexed into normal data structures.
			if entry.Meta.Ds == uint16(DataStructureCRDTOp) {
				op, uerr := crdt.UnmarshalOp(entry.Value)
				if uerr != nil {
					return uerr
				}
				db.datafileCrdtOps = append(db.datafileCrdtOps, op)
				continue
			}

			record := db.createRecordByModeWithFidAndOff(entry.fid, uint64(entry.off), &entry.Entry)

			if err = db.buildIdxes(record, &entry.Entry); err != nil {
				return err
			}

			db.KeyCount++

		}
		return nil
	}

	readEntriesFromFile := func() error {
		for {
			entry, err := f.readEntry(off)
			if err != nil {
				// whatever which logic branch it will choose, we will release the fd.
				_ = f.release()
				if errors.Is(err, io.EOF) || errors.Is(err, ErrIndexOutOfBound) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrEntryZero) || errors.Is(err, ErrHeaderSizeOutOfBounds) {
					break
				}
				if off >= db.opt.SegmentSize {
					break
				}

				return err
			}

			if entry == nil {
				break
			}

			entryWhenRecovery := &EntryWhenRecovery{
				Entry: *entry,
				fid:   fID,
				off:   off,
			}
			if dataInTx.txId == 0 {
				dataInTx.appendEntry(entryWhenRecovery)
				dataInTx.txId = entry.Meta.TxID
				dataInTx.startOff = off
			} else if dataInTx.isSameTx(entryWhenRecovery) {
				dataInTx.appendEntry(entryWhenRecovery)
			}

			if entry.Meta.Status == Committed {
				err := parseDataInTx()
				if err != nil {
					return err
				}
				dataInTx.reset()
				dataInTx.startOff = off
			}

			if !dataInTx.isSameTx(entryWhenRecovery) {
				dataInTx.reset()
				dataInTx.startOff = off
			}

			off += entry.Size()
		}

		if fID == db.MaxFileID {
			db.ActiveFile.ActualSize = off
			db.ActiveFile.writeOff = off
		}

		return nil
	}

	for _, dataID := range dataFileIds {
		off = 0
		fID = int64(dataID)
		dataPath := getDataPath(fID, db.opt.Dir)
		f, err = newFileRecovery(dataPath, db.opt.BufferSizeOfRecovery)
		if err != nil {
			return err
		}
		err := readEntriesFromFile()
		if err != nil {
			return err
		}
	}

	// Previously this function saved a cached `db.RecordCount` value.
	// Cached counters were removed in favor of the in-process deterministic
	// slot allocator. Returning with no assignment keeps behavior identical
	// while avoiding any persisted cached counters.
	return
}

func (db *DB) getRecordCount() (int64, error) {
	var res int64

	// Iterate through the BTree indices
	for _, btree := range db.Index.bTree.idx {
		res += int64(btree.Count())
	}

	// Iterate through the List indices
	for _, listItem := range db.Index.list.idx {
		for key := range listItem.Items {
			curLen, err := listItem.Size(key)
			if err != nil {
				return res, err
			}
			res += int64(curLen)
		}
	}

	// Iterate through the Set indices
	for _, setItem := range db.Index.set.idx {
		for key := range setItem.M {
			res += int64(setItem.SCard(key))
		}
	}

	// Iterate through the SortedSet indices
	for _, zsetItem := range db.Index.sortedSet.idx {
		for key := range zsetItem.M {
			curLen, err := zsetItem.ZCard(key)
			if err != nil {
				return res, err
			}
			res += int64(curLen)
		}
	}

	return res, nil
}

func (db *DB) buildBTreeIdx(record *Record, entry *Entry) error {
	key, meta := entry.Key, entry.Meta

	bucket, err := db.bm.GetBucketById(meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	// Use a per-bucket lock to limit contention on global DB mutex. This
	// makes index updates for different buckets proceed concurrently.
	bl := db.getBucketLock(bucketId)
	bl.Lock()
	defer bl.Unlock()
	// Ensure a concrete BTree exists for this bucket so getAtomicBTree will
	// lazily create an AtomicBTree snapshot from it.
	_ = db.Index.bTree.getWithDefault(bucketId)
	// Update TTL and btree via atomic COW mutate-and-swap for better read concurrency.
	// We still hold the per-bucket write lock to serialize concurrent commits to
	// the same bucket and to protect the ttl manager which is not atomic.
	ab := db.Index.getAtomicBTree(bucketId)
	if record.IsExpired() || meta.Flag == DataDeleteFlag {
		// Debug: log expired deletions during rebuild to help diagnose expiry-on-open tests.
		if record.IsExpired() {
			log.Printf("db.buildBTreeIdx: expired key detected bucket=%d key=%s ts=%d ttl=%d", bucketId, string(key), record.Timestamp, record.TTL)
		}
		db.tm.del(bucketId, string(key))
		// perform COW on atomic snapshot
		old := ab.load()
		nb := old.Copy()
		nb.Delete(key)
		// swap snapshot
		ab.ReplaceFromBTree(nb)
		// keep mutable btree map in sync
		db.Index.bTree.idx[bucketId] = nb.Copy()
		// fulltext: if we previously indexed this key, remove its terms (only if bucket opted in)
		if bucket.FulltextEnabled {
			if id, ok := db.Index.lookupDocID(bucketId, string(key)); ok {
				if terms, ok2 := db.Index.getDocTerms(bucketId, id); ok2 {
					ft := db.Index.getFulltext(bucketId)
					for _, t := range terms {
						ft.Remove(t, id)
					}
				}
				db.Index.deleteDocID(bucketId, string(key))
			}
		}
	} else {
		if meta.TTL != Persistent {
			db.tm.add(bucketId, string(key), db.expireTime(meta.Timestamp, meta.TTL), db.buildExpireCallback(bucket.Name, key))
		} else {
			db.tm.del(bucketId, string(key))
		}
		// perform COW on atomic snapshot
		old := ab.load()
		nb := old.Copy()
		nb.Insert(record)
		ab.ReplaceFromBTree(nb)
		// keep mutable btree map in sync
		db.Index.bTree.idx[bucketId] = nb.Copy()
		// fulltext: tokenize value (if present) and index terms
		if db.opt.EntryIdxMode == HintKeyValAndRAMIdxMode || len(record.Value) > 0 {
			val, _ := db.getValueByRecord(record)
			terms := tokenize(string(val))
			if len(terms) > 0 {
				// Only maintain per-bucket fulltext if the bucket opted in.
				if bucket.FulltextEnabled {
					docID := db.Index.assignDocID(bucketId, string(key))
					db.Index.setDocTerms(bucketId, docID, terms)
					ft := db.Index.getFulltext(bucketId)
					for _, t := range terms {
						ft.Add(t, docID)
					}
				}
			}
		}
		if db.opt.DebugLogs {
			log.Printf("db: buildBTreeIdx bucket=%d key=%s fid=%d off=%d", bucketId, string(key), record.FileID, record.DataPos)
		}
	}
	return nil
}

// SearchFulltext searches for terms in the given bucket. Returns an error
// ErrNoFulltextIndex if the bucket doesn't maintain a fulltext index.
func (db *DB) SearchFulltext(bucketName string, terms []string) (*roaring.Bitmap, error) {
	b, err := db.bm.GetBucket(DataStructureBTree, BucketName(bucketName))
	if err != nil {
		return nil, err
	}
	if !b.FulltextEnabled {
		return nil, ErrNoFulltextIndex
	}
	ft := db.Index.getFulltext(b.Id)
	return ft.SearchAnd(terms), nil
}

func (db *DB) expireTime(timestamp uint64, ttl uint32) time.Duration {
	now := time.UnixMilli(time.Now().UnixMilli())
	expireTime := time.UnixMilli(int64(timestamp))
	expireTime = expireTime.Add(time.Duration(int64(ttl)) * time.Second)
	return expireTime.Sub(now)
}

// tokenize is a minimal tokenizer: split on whitespace and non-letter/digit runes.
func tokenize(s string) []string {
	if s == "" {
		return nil
	}
	// simple split on spaces for now
	parts := strings.Fields(s)
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.ToLower(p)
		if p == "" {
			continue
		}
		res = append(res, p)
	}
	return res
}

func (db *DB) buildIdxes(record *Record, entry *Entry) error {
	meta := entry.Meta
	switch meta.Ds {
	case DataStructureBTree:
		return db.buildBTreeIdx(record, entry)
	case DataStructureList:
		if err := db.buildListIdx(record, entry); err != nil {
			return err
		}
	case DataStructureSet:
		if err := db.buildSetIdx(record, entry); err != nil {
			return err
		}
	case DataStructureSortedSet:
		if err := db.buildSortedSetIdx(record, entry); err != nil {
			return err
		}
	default:
		panic(fmt.Sprintf("there is an unexpected data structure that is unimplemented in our database.:%d", meta.Ds))
	}
	return nil
}

func (db *DB) deleteBucket(ds uint16, bucket BucketId) {
	if ds == DataStructureSet {
		db.Index.set.delete(bucket)
	}
	if ds == DataStructureSortedSet {
		db.Index.sortedSet.delete(bucket)
	}
	if ds == DataStructureBTree {
		db.Index.bTree.delete(bucket)
	}
	if ds == DataStructureList {
		db.Index.list.delete(bucket)
	}
}

// buildSetIdx builds set index when opening the DB.
func (db *DB) buildSetIdx(record *Record, entry *Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bm.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	bl := db.getBucketLock(bucketId)
	bl.Lock()
	defer bl.Unlock()

	// Always perform set mutations via AtomicSet to enforce atomic-only
	// mutation paths. Ensure a concrete Set exists, create or obtain an
	// AtomicSet snapshot, apply the mutation on the atomic snapshot and
	// then mirror the resulting snapshot back into the concrete index.
	s := db.Index.set.getWithDefault(bucketId)
	as := db.Index.getAtomicSet(bucketId)
	if as == nil {
		// create and cache an AtomicSet from the concrete set
		as = NewAtomicSet(s)
		db.Index.atomicSets[bucketId] = as
	}

	switch meta.Flag {
	case DataSetFlag:
		if err := as.SAdd(string(key), [][]byte{val}, []*Record{record}); err != nil {
			return fmt.Errorf("when build SetIdx SAdd atomic err: %s", err)
		}
	case DataDeleteFlag:
		if err := as.SRem(string(key), val); err != nil {
			return fmt.Errorf("when build SetIdx SRem atomic err: %s", err)
		}
	}

	// Mirror atomic snapshot into concrete index to keep both views consistent.
	// Perform a shallow clone of the snapshot into a new Set instance.
	snap := as.load()
	clone := NewSet()
	for k, m := range snap.M {
		clone.M[k] = make(map[uint32]*Record, len(m))
		for h, r := range m {
			clone.M[k][h] = r
		}
	}
	db.Index.set.idx[bucketId] = clone

	return nil
}

// buildSortedSetIdx builds sorted set index when opening the DB.
func (db *DB) buildSortedSetIdx(record *Record, entry *Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bm.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	bl := db.getBucketLock(bucketId)
	bl.Lock()
	defer bl.Unlock()

	// Ensure the concrete SortedSet index exists so reads (ZCard/ZMembers)
	// that access db.Index.sortedSet can see the entries. Using the concrete
	// index here keeps the in-memory state consistent with prior behavior.
	sorted := db.Index.sortedSet.getWithDefault(bucketId, db)

	switch meta.Flag {
	case DataZAddFlag:
		keyAndScore := strings.Split(string(key), SeparatorForZSetKey)
		if len(keyAndScore) == 2 {
			key := keyAndScore[0]
			score, _ := strconv2.StrToFloat64(keyAndScore[1])
			err = sorted.ZAdd(key, SCORE(score), val, record)
		}
	case DataZRemFlag:
		_, err = sorted.ZRem(string(key), val)
	case DataZRemRangeByRankFlag:
		start, end := splitIntIntStr(string(val), SeparatorForZSetKey)
		// no atomic wrapper helper for range remove; fallback to existing implementation
		err = sorted.ZRemRangeByRank(string(key), start, end)
	case DataZPopMaxFlag:
		_, _, err = sorted.ZPopMax(string(key))
	case DataZPopMinFlag:
		_, _, err = sorted.ZPopMin(string(key))
	}

	// We don't need to panic if sorted set is not found.
	if err != nil && !errors.Is(err, ErrSortedSetNotFound) {
		return fmt.Errorf("when build sortedSetIdx err: %s", err)
	}

	return nil
}

// buildListIdx builds List index when opening the DB.
func (db *DB) buildListIdx(record *Record, entry *Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bm.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	bl := db.getBucketLock(bucketId)
	bl.Lock()
	defer bl.Unlock()

	// Ensure the concrete list exists and create/return the AtomicList snapshot.
	// From now on we enforce atomic-only mutations: always operate via
	// AtomicList methods or clone the atomic snapshot, mutate the clone,
	// then publish using ReplaceFromList. No direct mutations of concrete
	// List are allowed here.
	_ = db.Index.getOrCreateList(bucketId) // ensures concrete list exists
	al := db.Index.getAtomicList(bucketId)

	if IsExpired(meta.TTL, meta.Timestamp) {
		return nil
	}

	switch meta.Flag {
	case DataExpireListFlag:
		// update TTL/TimeStamp on a cloned snapshot and publish
		t, _ := strconv2.StrToInt64(string(val))
		ttl := uint32(t)
		nl := cloneList(al.load())
		nl.TTL[string(key)] = ttl
		nl.TimeStamp[string(key)] = meta.Timestamp
		al.ReplaceFromList(nl)
		// Keep concrete list in sync for codepaths that still read it directly
		db.Index.list.idx[bucketId] = cloneList(al.load())
	case DataLPushFlag:
		err = al.LPush(string(key), record)
		if err == nil {
			// mirror the updated snapshot to the concrete index
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataRPushFlag:
		err = al.RPush(string(key), record)
		if err == nil {
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataLRemFlag:
		// operate on a cloned snapshot using existing helper which accepts *List
		nl := cloneList(al.load())
		err = db.buildListLRemIdx(val, nl, key)
		if err == nil {
			al.ReplaceFromList(nl)
			// mirror to concrete index
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataLPopFlag:
		_, err = al.LPop(string(key))
		if err == nil {
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataRPopFlag:
		_, err = al.RPop(string(key))
		if err == nil {
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataLTrimFlag:
		newKey, start := splitStringIntStr(string(key), SeparatorForListKey)
		end, _ := strconv2.StrToInt(string(val))
		nl := cloneList(al.load())
		err = nl.LTrim(newKey, start, end)
		if err == nil {
			al.ReplaceFromList(nl)
			// mirror to concrete index
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	case DataLRemByIndex:
		indexes, _ := UnmarshalInts(val)
		nl := cloneList(al.load())
		err = nl.LRemByIndex(string(key), indexes)
		if err == nil {
			al.ReplaceFromList(nl)
			// mirror to concrete index
			db.Index.list.idx[bucketId] = cloneList(al.load())
		}
	}

	if err != nil {
		return fmt.Errorf("when build listIdx err: %s", err)
	}

	return nil
}

func (db *DB) buildListLRemIdx(value []byte, l *List, key []byte) error {
	count, newValue := splitIntStringStr(string(value), SeparatorForListKey)

	return l.LRem(string(key), count, func(r *Record) (bool, error) {
		v, err := db.getValueByRecord(r)
		if err != nil {
			return false, err
		}
		return bytes.Equal([]byte(newValue), v), nil
	})
}

// buildIndexes builds indexes when db initialize resource.
func (db *DB) buildIndexes() (err error) {
	var (
		maxFileID   int64
		dataFileIds []int
	)

	maxFileID, dataFileIds = db.getMaxFileIDAndFileIDs()

	// init db.ActiveFile
	db.MaxFileID = maxFileID

	// set ActiveFile
	if err = db.setActiveFile(); err != nil {
		return
	}

	if dataFileIds == nil && maxFileID == 0 {
		return
	}

	// build hint index
	return db.parseDataFiles(dataFileIds)
}

func (db *DB) createRecordByModeWithFidAndOff(fid int64, off uint64, entry *Entry) *Record {
	record := NewRecord()

	record.WithKey(entry.Key).
		WithTimestamp(entry.Meta.Timestamp).
		WithTTL(entry.Meta.TTL).
		WithTxID(entry.Meta.TxID)

	if db.opt.EntryIdxMode == HintKeyValAndRAMIdxMode {
		record.WithValue(entry.Value)
	}

	if db.opt.EntryIdxMode == HintKeyAndRAMIdxMode {
		record.WithFileId(fid).
			WithDataPos(off).
			WithValueSize(uint32(len(entry.Value)))
	}

	return record
}

// getBucketLock returns a pointer to a per-bucket RWMutex. It will create one
// if it doesn't exist. Caller must not assume ownership; they should call
// Lock/Unlock or RLock/RUnlock on the returned mutex as needed.
func (db *DB) getBucketLock(bucketId BucketId) *sync.RWMutex {
	v, ok := db.bucketLocks.Load(bucketId)
	if ok {
		return v.(*sync.RWMutex)
	}
	m := &sync.RWMutex{}
	actual, _ := db.bucketLocks.LoadOrStore(bucketId, m)
	return actual.(*sync.RWMutex)
}

// managed calls a block of code that is fully contained in a transaction.
func (db *DB) managed(writable bool, fn func(tx *Tx) error) (err error) {
	var tx *Tx

	tx, err = db.Begin(writable)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic when executing tx, err is %+v", r)
		}
	}()

	// Begin() currently acquires the DB lock for writable tx. Do not lock
	// again here to avoid double-locking. If Begin's semantics are changed
	// in the future to not acquire the lock, this function must be updated
	// accordingly.
	if err = fn(tx); err == nil {
		err = tx.Commit()
	} else {
		if db.opt.ErrorHandler != nil {
			db.opt.ErrorHandler.HandleError(err)
		}

		if errRollback := tx.Rollback(); errRollback != nil {
			err = fmt.Errorf("%v. Rollback err: %v", err, errRollback)
		}
	}

	return err
}

func (db *DB) sendToWriteCh(tx *Tx) (*request, error) {
	req := requestPool.Get().(*request)
	req.reset()
	req.Wg.Add(1)
	req.tx = tx
	req.IncrRef()     // for db write
	db.writeCh <- req // Handled in doWrites.
	return req, nil
}

func (db *DB) checkListExpired() {
	db.Index.list.rangeIdx(func(l *List) {
		for key := range l.TTL {
			l.IsExpire(key)
		}
	})
}

// IsClose return the value that represents the status of DB
func (db *DB) IsClose() bool {
	return db.closed
}

func (db *DB) buildExpireCallback(bucket string, key []byte) func() {
	return func() {
		err := db.Update(func(tx *Tx) error {
			b, err := tx.db.bm.GetBucket(DataStructureBTree, bucket)
			if err != nil {
				return err
			}
			bucketId := b.Id
			if db.tm.exist(bucketId, string(key)) {
				return tx.Delete(bucket, key)
			}
			return nil
		})
		if err != nil {
			if db.opt.DebugLogs {
				log.Printf("occur error when expired deletion, error: %v", err.Error())
			}
		}
	}
}

func (db *DB) rebuildBucketManager() error {
	bucketFilePath := db.opt.Dir + "/" + BucketStoreFileName
	f, err := newFileRecovery(bucketFilePath, db.opt.BufferSizeOfRecovery)
	if err != nil {
		return nil
	}
	bucketRequest := make([]*bucketSubmitRequest, 0)

	for {
		bucket, err := f.readBucket()
		if err != nil {
			// whatever which logic branch it will choose, we will release the fd.
			_ = f.release()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			} else {
				return err
			}
		}
		bucketRequest = append(bucketRequest, &bucketSubmitRequest{
			ds:     bucket.Ds,
			name:   BucketName(bucket.Name),
			bucket: bucket,
		})
	}

	if len(bucketRequest) > 0 {
		err = db.bm.SubmitPendingBucketChange(bucketRequest)
		if err != nil {
			return err
		}
	}
	return nil
}
