# Operation-based OR-Map design for KV (bmdb)

This document outlines an operation-based (op-based) OR-Map design suitable for bmdb's KV data structure.

Goals
- Provide an op-based, idempotent, and replayable format for KV mutations (set/delete).
- Support local append-only op log for durability and replay on startup.
- Provide deterministic merge semantics across replicas (optional future replication).

Op format
- Each op is a struct with fields:
  - Type: string (e.g. "kv:set", "kv:del")
  - BucketId: uint64 (authoritative bucket id)
  - Key: string (the key within the bucket)
  - Value: []byte (only for kv:set)
  - Actor: string (node id or client id)
  - Seq: uint64 (per-actor monotonically increasing sequence)
  - Timestamp: uint64 (wallclock or logical time, optional)

Encoding
- Use a compact binary encoding for on-disk log (e.g., marshaled protobuf or custom TLV). The existing crdt.Log can store []byte payloads; encode Op to bytes.

Apply semantics (Manager.Apply)
- Manager keeps per-bucket ORMap state: map[key] -> Entry{value, dots: set of (actor,seq) additions, tombstones: set of (actor,seq) removals}
- kv:set: add dot (actor,seq) to additions for the key and attach value. If a later kv:set with higher (actor,seq) arrives, it will add its dot; last-writer-visible value is determined by causal ordering rules.
- kv:del: add dot(s) to tombstones for the key (e.g., tombstone can be the same dot as the deletion op). When tombstone covers all known addition dots for a key, the key is treated as deleted.

Idempotence & causality
- Since ops are (actor,seq) identified, re-applying an op is a no-op if the dot already exists in additions/tombstones.
- To choose visible value for a key when multiple addition dots exist, use an ordering: LWW on (actor,seq) with tie-breaker actor id lexicographically, or maintain application-specific resolution.

Snapshotting & compaction
- Periodically snapshot in-memory ORMap to disk and truncate op log up to snapshot point.
- Compaction policy: when tombstone covers addition dots and removals are older than compaction horizon, remove both additions and tombstones for the key.

Replay
- On startup, replay op log in append order. Each op.Add should be idempotent. For cross-node merges, exchange ops and reapply.

Implementation steps
1. Formalize Op struct and encode/decode helpers in `crdt` package.
2. Extend `crdt.Manager` to maintain an ORMap for KV: per-bucket map[string]*ORMapEntry.
3. In transactional commit, pre-append kv ops (kv:set/kv:del) to crdt.Log before committing in datafile; ensure crash-safety ordering (log append -> file append -> fsync order) as is done for other CRDT ops.
4. Implement Manager.Apply to apply kv ops with idempotence.
5. Add snapshot/compaction API.

Tests
- unit tests for Apply idempotence, concurrent actor sequences, snapshot+replay integrity.

Notes
- This design is intentionally conservative. For full distributed guarantees, consider vector clocks or causal stable markers.
