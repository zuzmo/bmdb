package crdt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
)

// RGANode holds a node id and value; tombstone if value==nil
type RGANode struct {
	id    string
	value []byte
}

// RGA holds a slice of nodes. Readers are lock-free via atomic snapshot; writers
// perform copy-on-write to append or tombstone nodes.
type RGA struct {
	mu sync.Mutex
	v  atomic.Value // stores []*RGANode
}

func NewRGA() *RGA {
	r := &RGA{}
	r.v.Store(make([]*RGANode, 0))
	return r
}

func (r *RGA) Apply(op Op) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.v.Load().([]*RGANode)
	// clone slice
	nb := make([]*RGANode, len(old))
	copy(nb, old)
	switch op.Type {
	case "list:append":
		id := op.Actor + "#" + strconv.FormatUint(op.Seq, 10)
		nb = append(nb, &RGANode{id: id, value: append([]byte(nil), op.Value...)})
	case "list:remove":
		target := string(op.Value)
		for _, n := range nb {
			if n != nil && n.id == target {
				n.value = nil
				break
			}
		}
	default:
		return errors.New("unknown op")
	}
	r.v.Store(nb)
	return nil
}

// Snapshot serializes RGA as: [N:4] repeated { [IDLEN:2] id, [V:4] valLen, [val bytes] }
// A tombstone has valLen == 0.
func (r *RGA) Snapshot() ([]byte, error) {
	nodes := r.v.Load().([]*RGANode)
	buf := &bytes.Buffer{}
	binary.Write(buf, binary.BigEndian, uint32(len(nodes)))
	for _, n := range nodes {
		idb := []byte(n.id)
		binary.Write(buf, binary.BigEndian, uint16(len(idb)))
		buf.Write(idb)
		if n.value == nil {
			binary.Write(buf, binary.BigEndian, uint32(0))
		} else {
			binary.Write(buf, binary.BigEndian, uint32(len(n.value)))
			buf.Write(n.value)
		}
	}
	return buf.Bytes(), nil
}
