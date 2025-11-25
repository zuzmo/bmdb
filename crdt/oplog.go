package crdt

import (
	"sort"
	"sync/atomic"
	"time"
)

// Simple operation-log based RGA prototype.
// This stores an append-only operation log (per-list). Reads compute the
// visible sequence by folding the op log. Writes append ops with CAS to
// an atomic pointer to a slice, ensuring lock-free append semantics.

// RGA-specific op types to avoid clashing with package-level Op
type ROpType int

const (
	ROpInsert ROpType = iota
	ROpDelete
)

type ROpID uint64

type ROp struct {
	ID    ROpID
	Type  ROpType
	Prev  ROpID  // reference to previous element (0 means head)
	Value []byte // payload for inserts
	Ts    int64  // timestamp for ordering tie-break
}

// opslice is a named slice type so we can use atomic.Pointer on it.
type opslice []ROp

// OpLog holds an atomic pointer to the current op slice.
// Appends are done via CAS loops (lock-free from the caller's perspective).
type OpLog struct {
	ptr atomic.Pointer[opslice]
}

// NewOpLog creates an empty op log.
func NewOpLog() *OpLog {
	ol := &OpLog{}
	empty := make(opslice, 0)
	ol.ptr.Store(&empty)
	return ol
}

func (ol *OpLog) load() *opslice {
	p := ol.ptr.Load()
	if p == nil {
		empty := make(opslice, 0)
		return &empty
	}
	return p
}

// Append atomically appends an op to the op log.
func (ol *OpLog) Append(op ROp) {
	for {
		oldp := ol.ptr.Load()
		var old opslice
		if oldp != nil {
			old = *oldp
		} else {
			old = opslice{}
		}
		// make a new slice with capacity for append
		newSlice := make(opslice, len(old)+1)
		copy(newSlice, old)
		newSlice[len(old)] = op
		if ol.ptr.CompareAndSwap(oldp, &newSlice) {
			return
		}
		// retry on CAS failure
	}
}

// Sequence computes the visible list by folding the op log into a tree
// (RGA-like) and traversing from head (Prev==0). Concurrent inserts after
// the same prev are ordered by Op.ID (deterministic tie-break).
func (ol *OpLog) Sequence() [][]byte {
	ops := ol.load()
	// Build node map and children relations
	nodes := make(map[ROpID]ROp)
	children := make(map[ROpID][]ROpID) // prev -> list of child ids in insertion order
	tomb := make(map[ROpID]bool)
	for _, op := range *ops {
		switch op.Type {
		case ROpInsert:
			nodes[op.ID] = op
			children[op.Prev] = append(children[op.Prev], op.ID)
		case ROpDelete:
			tomb[op.ID] = true
		}
	}
	// deterministic ordering: sort children slices by OpID
	for pid := range children {
		s := children[pid]
		sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
		children[pid] = s
	}
	// traverse
	var out [][]byte
	var traverse func(id ROpID)
	traverse = func(id ROpID) {
		for _, cid := range children[id] {
			if !tomb[cid] {
				op := nodes[cid]
				// append value snapshot
				v := make([]byte, len(op.Value))
				copy(v, op.Value)
				out = append(out, v)
			}
			traverse(cid)
		}
	}
	traverse(0)
	return out
}

// Helper: create an insert op with unique ID using given id source
func NewRgaInsertOp(id ROpID, prev ROpID, value []byte) ROp {
	return ROp{
		ID:    id,
		Type:  ROpInsert,
		Prev:  prev,
		Value: value,
		Ts:    time.Now().UnixNano(),
	}
}

// Helper: create a delete op
func NewRgaDeleteOp(id ROpID) ROp {
	return ROp{ID: id, Type: ROpDelete, Ts: time.Now().UnixNano()}
}
