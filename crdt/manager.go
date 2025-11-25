package crdt

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// Manager keeps CRDT instances per bucket and provides replay handler.
type Manager struct {
	mu sync.Mutex
	// per-bucket maps of key->CRDT
	orsets map[int]map[string]*ORSet // bucketId -> (key -> ORSet)
	rgas   map[int]map[string]*RGA   // bucketId -> (key -> RGA)
	// simple per-bucket KV store for kv:set/kv:del ops (PoC)
	ormaps map[int]*ORMap
}

func NewManager() *Manager {
	return &Manager{
		orsets: make(map[int]map[string]*ORSet),
		rgas:   make(map[int]map[string]*RGA),
		ormaps: make(map[int]*ORMap),
	}
}

// Apply applies an Op to the appropriate CRDT instance.
func (m *Manager) Apply(op Op, bucketId int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch op.Type {
	case "kv:set", "kv:del":
		if _, ok := m.ormaps[bucketId]; !ok {
			m.ormaps[bucketId] = NewORMap()
		}
		return m.ormaps[bucketId].Apply(op)
	case "set:add", "set:rem":
		// Expect op.Key to be "bucketId:subkey" or store subkey in op.Actor if needed.
		// We'll parse op.Key as "<bucketId>:<subkey>" on replay; when caller passes bucketId
		// separately we assume op.Key holds the subkey.
		key := op.Key
		mks, ok := m.orsets[bucketId]
		if !ok {
			mks = make(map[string]*ORSet)
			m.orsets[bucketId] = mks
		}
		s, ok := mks[key]
		if !ok {
			s = NewORSet()
			mks[key] = s
		}
		return s.Apply(op)
	case "list:append", "list:remove":
		key := op.Key
		mks, ok := m.rgas[bucketId]
		if !ok {
			mks = make(map[string]*RGA)
			m.rgas[bucketId] = mks
		}
		r, ok := mks[key]
		if !ok {
			r = NewRGA()
			mks[key] = r
		}
		return r.Apply(op)
	default:
		return fmt.Errorf("unsupported op type: %s", op.Type)
	}
}

// ReplayHandler returns a function that can be passed to Log.Replay. It assumes
// the Op.Key encodes the bucketId as decimal string; the caller must provide a
// mapping if different.
func (m *Manager) ReplayHandler(keyToBucket func(string) (int, error)) func(Op) error {
	return func(op Op) error {
		// Support two formats for Op.Key:
		//  - "<bucketId>" (legacy)
		//  - "<bucketId>:<subkey>" (new per-key)
		var bid int
		var subkey string
		if idx := strings.IndexByte(op.Key, ':'); idx >= 0 {
			// split on first ':'
			idStr := op.Key[:idx]
			subkey = op.Key[idx+1:]
			b, err := strconv.Atoi(idStr)
			if err != nil {
				return err
			}
			bid = b
		} else {
			b, err := keyToBucket(op.Key)
			if err != nil {
				return err
			}
			bid = b
		}
		// pass subkey as op.Key to Apply
		op.Key = subkey
		return m.Apply(op, bid)
	}
}

// SnapshotAll returns snapshots per bucket for both ORSet and RGA.
func (m *Manager) SnapshotAll() (map[string][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	snaps := make(map[string][]byte)
	for bid, mks := range m.orsets {
		for key, s := range mks {
			b, err := s.Snapshot()
			if err != nil {
				return nil, err
			}
			snaps[fmt.Sprintf("set:%d:%s", bid, key)] = b
		}
	}
	for bid, mks := range m.rgas {
		for key, r := range mks {
			b, err := r.Snapshot()
			if err != nil {
				return nil, err
			}
			snaps[fmt.Sprintf("rga:%d:%s", bid, key)] = b
		}
	}
	// include kv snapshots
	for bid, ormap := range m.ormaps {
		if ormap == nil {
			continue
		}
		b, err := ormap.Snapshot()
		if err != nil {
			return nil, err
		}
		snaps[fmt.Sprintf("kv:%d", bid)] = b
	}
	return snaps, nil
}

// GetVisible returns the visible KV value for given bucketId and key if present.
// It is a fast, read-only accessor around the ORMap snapshot and does not
// perform any locking beyond Manager.mu.
func (m *Manager) GetVisible(bucketId int, key string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ormap, ok := m.ormaps[bucketId]; ok && ormap != nil {
		return ormap.GetVisible(key)
	}
	return nil, false
}

// Compact writes snapshots to snapshotDir and returns the map of snapshot paths.
func (m *Manager) Compact(snapshotDir string) (map[string]string, error) {
	snaps, err := m.SnapshotAll()
	if err != nil {
		return nil, err
	}
	res := make(map[string]string)
	for name, data := range snaps {
		path := filepath.Join(snapshotDir, name+".snap")
		if err := writeFileAtomic(path, data); err != nil {
			return nil, err
		}
		res[name] = path
	}
	return res, nil
}

// writeFileAtomic writes data to a temp file then renames it into place.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp := filepath.Join(dir, ".tmp_crdt_snapshot")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
