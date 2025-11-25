package bmdb

import (
	"sync"
	"testing"
	"time"
)

func TestSlotAllocatorBasic(t *testing.T) {
	alloc := NewSlotAllocator(5)
	if alloc == nil {
		t.Fatal("expected non-nil allocator")
	}
	if avail := alloc.Available(); avail != 5 {
		t.Fatalf("expected 5 tokens available, got %d", avail)
	}
	ok := alloc.Acquire(3)
	if !ok {
		t.Fatal("expected acquire(3) to succeed")
	}
	if alloc.Available() != 2 {
		t.Fatalf("expected 2 tokens after acquire, got %d", alloc.Available())
	}
	alloc.Release(2)
	if alloc.Available() != 4 {
		t.Fatalf("expected 4 tokens after release, got %d", alloc.Available())
	}
}

func TestSlotAllocatorConcurrent(t *testing.T) {
	alloc := NewSlotAllocator(10)
	if alloc == nil {
		t.Fatal("expected non-nil allocator")
	}

	var wg sync.WaitGroup
	n := 5
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if !alloc.Acquire(2) {
				t.Errorf("goroutine failed to acquire 2 tokens")
				return
			}
			// hold tokens briefly
			time.Sleep(10 * time.Millisecond)
			alloc.Release(2)
		}()
	}
	wg.Wait()

	if alloc.Available() != 10 {
		t.Fatalf("expected 10 tokens after all releases, got %d", alloc.Available())
	}
}

func TestSlotAllocatorOverflowRelease(t *testing.T) {
	alloc := NewSlotAllocator(3)
	if !alloc.Acquire(3) {
		t.Fatal("expected acquire(3) to succeed")
	}
	// releasing more than capacity should not panic and should cap at capacity
	alloc.Release(5)
	if alloc.Available() != 3 {
		t.Fatalf("expected 3 tokens after overflow release, got %d", alloc.Available())
	}
}

func TestSlotAllocatorNilOrZero(t *testing.T) {
	if NewSlotAllocator(0) != nil {
		t.Fatal("expected nil allocator for cap 0")
	}
	var a *SlotAllocator
	if a.Available() != 0 {
		t.Fatal("expected available 0 for nil allocator")
	}
	// Acquire/Release on nil allocator should be safe no-ops
	a.Acquire(1)
	a.Release(1)
}
