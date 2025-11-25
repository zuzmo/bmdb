package crdt

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func TestOpLogConcurrentAppend(t *testing.T) {
	ol := NewOpLog()
	var idGen uint64
	const goroutines = 10
	const perG = 100
	wg := sync.WaitGroup{}
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				id := ROpID(atomic.AddUint64(&idGen, 1))
				op := NewRgaInsertOp(id, 0, []byte(strconv.FormatUint(uint64(id), 10)))
				ol.Append(op)
			}
		}()
	}
	wg.Wait()

	seq := ol.Sequence()
	expected := goroutines * perG
	if len(seq) != expected {
		t.Fatalf("expected %d entries, got %d", expected, len(seq))
	}

	// Because all inserts used Prev==0, Sequence should order by ROpID ascending.
	// Verify monotonic increasing numeric values encoded as strings.
	prev := uint64(0)
	for i, v := range seq {
		num, err := strconv.ParseUint(string(v), 10, 64)
		if err != nil {
			t.Fatalf("invalid value at index %d: %v", i, err)
		}
		if num <= prev {
			t.Fatalf("sequence not strictly increasing at index %d: %d <= %d", i, num, prev)
		}
		prev = num
	}
}
