package bmdb

import (
	"testing"
)

func TestAtomicListBasic(t *testing.T) {
	l := NewList()
	// create a list and push some items
	r1 := &Record{Value: []byte("v1")}
	// List.LPush expects an encoded key (seq + user_key). Use a simple seq.
	seq1 := uint64(initialListSeq)
	enc1 := string(encodeListKey([]byte("mylist"), seq1))
	r1.Key = encodeListKey([]byte("mylist"), seq1)
	if err := l.LPush(enc1, r1); err != nil {
		t.Fatalf("LPush failed: %v", err)
	}
	al := NewAtomicList(l)

	// snapshot read should see existing value
	items, err := al.LRange("mylist", 0, 10)
	if err != nil {
		t.Fatalf("LRange failed: %v", err)
	}
	if len(items) != 1 || string(items[0].Value) != "v1" {
		t.Fatalf("unexpected items: %#v", items)
	}

	// mutate via atomic wrapper
	r2 := &Record{Value: []byte("v2")}
	seq2 := uint64(initialListSeq) + 1
	enc2 := string(encodeListKey([]byte("mylist"), seq2))
	r2.Key = encodeListKey([]byte("mylist"), seq2)
	if err := al.RPush(enc2, r2); err != nil {
		t.Fatalf("RPush failed: %v", err)
	}
	items2, _ := al.LRange("mylist", 0, 10)
	if len(items2) != 2 {
		t.Fatalf("expected 2 items after RPush, got %d", len(items2))
	}
}
