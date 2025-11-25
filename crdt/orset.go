package crdt

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
)

// ORSet - Observed-Remove Set implementation using atomic snapshots for
// lock-free readers and copy-on-write for writers.
type ORSet struct {
	mu sync.Mutex
	v  atomic.Value // stores map[string]map[string]uint64
}

func NewORSet() *ORSet {
	s := &ORSet{}
	s.v.Store(make(map[string]map[string]uint64))
	return s
}

// Apply performs a COW update for writers.
func (s *ORSet) Apply(op Op) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.v.Load().(map[string]map[string]uint64)
	// shallow clone outer map
	nb := make(map[string]map[string]uint64, len(old))
	for k, m := range old {
		nm := make(map[string]uint64, len(m))
		for a, seq := range m {
			nm[a] = seq
		}
		nb[k] = nm
	}
	switch op.Type {
	case "set:add":
		val := string(op.Value)
		m, ok := nb[val]
		if !ok {
			m = make(map[string]uint64)
			nb[val] = m
		}
		if existing, ok := m[op.Actor]; !ok || op.Seq > existing {
			m[op.Actor] = op.Seq
		}
	case "set:rem":
		delete(nb, string(op.Value))
	}
	s.v.Store(nb)
	return nil
}

// Snapshot serializes the ORSet into a compact binary format. Readers are
// lock-free and operate on a consistent snapshot of the map.
func (s *ORSet) Snapshot() ([]byte, error) {
	m := s.v.Load().(map[string]map[string]uint64)
	buf := &bytes.Buffer{}
	binary.Write(buf, binary.BigEndian, uint32(len(m)))
	for val, actors := range m {
		vb := []byte(val)
		binary.Write(buf, binary.BigEndian, uint16(len(vb)))
		buf.Write(vb)
		binary.Write(buf, binary.BigEndian, uint16(len(actors)))
		for actor, seq := range actors {
			ab := []byte(actor)
			buf.WriteByte(byte(len(ab)))
			buf.Write(ab)
			binary.Write(buf, binary.BigEndian, seq)
		}
	}
	return buf.Bytes(), nil
}
