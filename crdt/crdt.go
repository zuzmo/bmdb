package crdt

// This package contains CRDT data structure implementations used to enable
// multi-process, multi-writer modes for BMDB. These are scaffolding pieces
// and will be integrated into the main DB code path behind an Options flag.

// Op is a generic operation record that can be persisted to the delta log.
type Op struct {
	// Type is e.g. "set:add", "list:insert", etc.
	Type string
	// Key is the bucket/key this operation targets.
	Key string
	// Value is the payload (encoded as bytes).
	Value []byte
	// Actor is a unique identifier for the origin (e.g. pid+nodeid)
	Actor string
	// Timestamp or sequence number for causal ordering.
	Seq uint64
}

// CRDT is the minimal interface for a CRDT instance to which ops can be applied.
type CRDT interface {
	Apply(op Op) error
	Snapshot() ([]byte, error)
}

// Debug controls verbose logging within the crdt package (set by DB during Open).
var Debug = false
