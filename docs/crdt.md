CRDT design and multiprocess integration

Overview

This repository includes an optional CRDT-based subsystem designed to allow multiple processes to append write-intent operations to a shared, append-only op log on disk and then replay them into an in-memory CRDT Manager on open. The public DB API is unchanged; CRDT integration is an under-the-hood durability/replication helper for concurrent writer processes.

High-level components

- Op log (crdt/op.log)
  - Format: 4-byte big-endian length prefix followed by a compact binary-encoded Op.
  - Appends are done using a single write() call on a file opened with O_APPEND to avoid interleaving across processes.
  - Optional per-append fsync controlled by Options.CRDTSyncOnAppend. Tools and helper programs often batch appends and rely on a final Sync/Close for performance.

- Wire format (crdt/codec.go)
  - Compact binary Marshal/Unmarshal of CRDT Op structures: Type, Key, Value, Actor, Seq.

- Manager (crdt/manager.go)
  - Maintains per-bucket CRDT datastructures (RGA for lists, ORSet-like for sets, etc.).
  - Supports Apply(op, bucketId) and SnapshotAll().
  - Replay semantics expect op.Key to contain just the subkey (bucket-local key) when calling Apply.

- Authoritative bucket id encoding
  - To make cross-process replay robust, writers encode authoritative bucket id in the op key using the prefix: "B<bid>|<ds>|<bucketName>:<subkey>".
  - The replay path accepts both the new authoritative format as well as legacy formats (numeric bucket IDs or plain "<ds>|<bucketName>:<subkey>").

Design goals and trade-offs

- Avoid changing public DB API. All CRDT work is optional and controlled by Options.
- Allow multiple processes to append safely to the same op.log without interleaving by relying on O_APPEND and single write() semantics.
- Keep replay deterministic and idempotent — writer processes include an authoritative bucket id when possible.
- Minimize syscall overhead: helper programs commonly batch appends and call Sync once at the end (Option C in earlier discussions).

Step-by-step: enable CRDT debug logs

1. When opening the DB, enable CRDT in Options and (optionally) diagnostics:

```go
opt := bmdb.DefaultOptions
opt.EnableCRDT = true
opt.CRDTDir = "/path/to/db/crdt" // optional, defaults to Dir/crdt
opt.CRDTSyncOnAppend = false      // batch-mode for helpers
opt.CRDTDebugLogs = true          // turn on CRDT only debug
opt.DebugLogs = false             // general debug if you want more

db, err := bmdb.Open(opt)
```

2. Run the external multiprocess integration script (recommended for true OS-process testing):

```bash
bash scripts/run_crdt_integration.sh
```

This script builds helper-like programs, spawns several processes that append CRDT ops to the shared `op.log`, and then runs the `tools/crdt_check` program to replay the log and verify snapshots.

3. Opt-in go test for OS-process path

If you want to exercise the subprocess-based test inside `go test`, set the environment variable `RUN_CRDT_OS=1` before running the specific test. This is opt-in to avoid flakiness in CI:

```bash
RUN_CRDT_OS=1 go test -run TestCRDTOSIntegration -v
```

4. Deterministic unit tests

For CI-friendly unit tests, the repository contains an in-process fallback stress test that runs writer workers inside the same process. This is the default for `go test` to keep tests stable.

5. Debugging artifacts

If you need to inspect on-disk artifacts produced by helpers, set `CRDTPreserve=true` in the environment when running the helpers/scripts. The integration and helper flows will preserve temporary directories for inspection.

Notes and further reading

- The CRDT subsystem is intentionally small and focused on providing a durable, replayable op-log for concurrent appenders. If you need stronger guarantees across crashes and restarts, tune `CRDTSyncOnAppend` or rely on batched appends + a final Sync on exit.
- For code-level understanding, inspect `crdt/log.go` (append/replay), `crdt/codec.go` (wire codec), and `crdt/manager.go` (Apply/Snapshot handling).

If you'd like, I can add a small Makefile target to automate the integration script and/or add a CI job snippet that runs the integration periodically as an extended test.
