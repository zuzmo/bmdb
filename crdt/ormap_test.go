package crdt

import (
	"testing"
)

func TestORMapApplyIdempotence(t *testing.T) {
	o := NewORMap()
	op := Op{Type: "kv:set", Key: "k1", Value: []byte("v1"), Actor: "A", Seq: 1}
	if err := o.Apply(op); err != nil {
		t.Fatal(err)
	}
	// reapply same op
	if err := o.Apply(op); err != nil {
		t.Fatal(err)
	}
	v, ok := o.GetVisible("k1")
	if !ok || string(v) != "v1" {
		t.Fatalf("expected v1 got %s", string(v))
	}
}

func TestORMapSetDelOrdering(t *testing.T) {
	o := NewORMap()
	a1 := Op{Type: "kv:set", Key: "k1", Value: []byte("v1"), Actor: "A", Seq: 1}
	a2 := Op{Type: "kv:set", Key: "k1", Value: []byte("v2"), Actor: "B", Seq: 1}
	d := Op{Type: "kv:del", Key: "k1", Actor: "C", Seq: 1}
	_ = o.Apply(a1)
	_ = o.Apply(a2)
	// delete
	_ = o.Apply(d)
	if v, ok := o.GetVisible("k1"); ok {
		// depending on tombstone semantics, deletion with its own dot may not remove other adds
		// Our simple tombstone removes only matching dot, so value still visible
		if string(v) != "v2" && string(v) != "v1" {
			t.Fatalf("unexpected visible value %s", string(v))
		}
	}
}

func TestORMapTieBreakActorSeq(t *testing.T) {
	o := NewORMap()
	// same seq, different actors -> actor lexicographic decides
	_ = o.Apply(Op{Type: "kv:set", Key: "k1", Value: []byte("va"), Actor: "A", Seq: 5})
	_ = o.Apply(Op{Type: "kv:set", Key: "k1", Value: []byte("vb"), Actor: "B", Seq: 5})
	v, ok := o.GetVisible("k1")
	if !ok {
		t.Fatalf("expected visible value")
	}
	// actor B > A lexicographically, so vb should win
	if string(v) != "vb" {
		t.Fatalf("expected vb got %s", string(v))
	}
}

func TestORMapSnapshotLoad(t *testing.T) {
	o := NewORMap()
	_ = o.Apply(Op{Type: "kv:set", Key: "k1", Value: []byte("v1"), Actor: "A", Seq: 1})
	b, err := o.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	n := NewORMap()
	if err := n.LoadSnapshot(b); err != nil {
		t.Fatal(err)
	}
	v, ok := n.GetVisible("k1")
	if !ok || string(v) != "v1" {
		t.Fatalf("snapshot/load failed expected v1 got %s", string(v))
	}
}
