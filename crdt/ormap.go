package crdt

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// ORMapEntry stores per-key addition dots and the latest value associated with
// each dot. For simplicity we represent a dot as Actor:Seq string.
type ORMapEntry struct {
	Adds map[string][]byte // dot -> value
	Tomb map[string]struct{}
}

func NewORMapEntry() *ORMapEntry {
	return &ORMapEntry{Adds: make(map[string][]byte), Tomb: make(map[string]struct{})}
}

// ORMap is a simple op-based OR-Map keyed by string.
type ORMap struct {
	M map[string]*ORMapEntry
}

func NewORMap() *ORMap { return &ORMap{M: make(map[string]*ORMapEntry)} }

// helper to encode dot
func dot(actor string, seq uint64) string {
	return fmt.Sprintf("%s:%d", actor, seq)
}

// Apply handles kv:set and kv:del. For kv:set Op.Value contains the value
// and Op.Actor/Op.Seq identify the dot.
func (o *ORMap) Apply(op Op) error {
	switch op.Type {
	case "kv:set":
		if op.Value == nil {
			return nil
		}
		if _, ok := o.M[op.Key]; !ok {
			o.M[op.Key] = NewORMapEntry()
		}
		d := dot(op.Actor, op.Seq)
		// idempotent: overwrite if dot exists
		v := make([]byte, len(op.Value))
		copy(v, op.Value)
		o.M[op.Key].Adds[d] = v
		// remove tombstone if present for same dot
		delete(o.M[op.Key].Tomb, d)
		return nil
	case "kv:del":
		// Ensure entry exists
		if _, ok := o.M[op.Key]; !ok {
			o.M[op.Key] = NewORMapEntry()
		}
		// Tombstone all existing add dots for this key so the key is no longer visible.
		for addDot := range o.M[op.Key].Adds {
			o.M[op.Key].Tomb[addDot] = struct{}{}
		}
		// Also record the delete dot itself for causal history.
		d := dot(op.Actor, op.Seq)
		o.M[op.Key].Tomb[d] = struct{}{}
		return nil
	default:
		return fmt.Errorf("unsupported ormap op: %s", op.Type)
	}
}

// Snapshot encodes the ORMap into bytes for persistence.
func (o *ORMap) Snapshot() ([]byte, error) {
	return json.Marshal(o.M)
}

// LoadSnapshot restores ORMap state from bytes.
func (o *ORMap) LoadSnapshot(b []byte) error {
	var m map[string]*ORMapEntry
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	o.M = m
	return nil
}

// GetVisible returns the currently visible value for key based on simple LWW
// semantics: pick the add with lexicographically largest dot not tombstoned.
func (o *ORMap) GetVisible(key string) ([]byte, bool) {
	ent, ok := o.M[key]
	if !ok {
		return nil, false
	}
	// find the add with largest Seq (numeric). If Seq ties, tie-break by Actor (lexicographic).
	var bestActor string
	var bestSeq uint64
	var found bool
	for d := range ent.Adds {
		if _, tomb := ent.Tomb[d]; tomb {
			continue
		}
		// parse dot = actor:seq
		idx := strings.LastIndex(d, ":")
		if idx < 0 {
			// malformed dot, skip
			continue
		}
		actor := d[:idx]
		seqStr := d[idx+1:]
		seq, err := strconv.ParseUint(seqStr, 10, 64)
		if err != nil {
			continue
		}
		if !found || seq > bestSeq || (seq == bestSeq && actor > bestActor) {
			bestSeq = seq
			bestActor = actor
			found = true
		}
	}
	if !found {
		return nil, false
	}
	winner := dot(bestActor, bestSeq)
	v := ent.Adds[winner]
	return v, true
}
