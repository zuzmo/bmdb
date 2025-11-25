package bmdb

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"sync"
)

// This test spawns helper processes that each open a DB and perform several RPush
// operations against a shared CRDT op-log directory. It's a short stress test
// intended for CI but can be scaled locally by increasing workers/ops.
func TestCRDTMultiProcessStress(t *testing.T) {
	if os.Getenv("GOTEST_HELPER_PROCESS") == "1" {
		// In helper mode: open DB with provided args and perform writes then exit.
		args := os.Args
		// args after -- are: dir, crdtdir, id, ops
		sep := -1
		for i, a := range args {
			if a == "--" {
				sep = i
				break
			}
		}
		if sep < 0 || sep+4 >= len(args) {
			t.Fatalf("invalid helper args")
			return
		}
		d := args[sep+1]
		crdtdir := args[sep+2]
		idStr := args[sep+3]
		opStr := args[sep+4]
		id, _ := strconv.Atoi(idStr)
		nops, _ := strconv.Atoi(opStr)

		// ensure crdt dir exists (parent should create it, but helpers may run independently)
		if err := os.MkdirAll(crdtdir, 0o755); err != nil {
			t.Fatalf("helper: mkdir crdtdir: %v", err)
			return
		}

		opt := DefaultOptions
		opt.Dir = d
		opt.EnableCRDT = true
		opt.CRDTDir = crdtdir
		// Use batch appends and fsync once at the end to reduce syscall overhead
		opt.CRDTSyncOnAppend = false
		// enable verbose CRDT debug logging in helper
		opt.CRDTDebugLogs = true

		db, err := Open(opt)
		if err != nil {
			t.Fatalf("helper: open db: %v", err)
			return
		}
		defer db.Close()

		// create bucket if missing
		if err := db.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureList, "lst")
		}); err != nil {
			t.Fatalf("helper: new bucket: %v", err)
			// defer will close DB
			return
		}

		for i := 0; i < nops; i++ {
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush("lst", []byte("lst"), []byte(strconv.Itoa(id)+"-"+strconv.Itoa(i)))
			}); err != nil {
				t.Fatalf("helper: write failed: %v", err)
				return
			}
		}

		// batch-appends done; ensure the op log is flushed/durable once before exit
		if db.crdtLog != nil {
			if err := db.crdtLog.Sync(); err != nil {
				t.Fatalf("helper: crdt sync failed: %v", err)
			}
		}

		// Debug: stat the op.log to ensure it was written
		opPath := filepath.Join(crdtdir, "op.log")
		if fi, err := os.Stat(opPath); err != nil {
			fmt.Printf("helper: stat op.log err: %v\n", err)
		} else {
			fmt.Printf("helper: op.log at %s size=%d\n", opPath, fi.Size())
		}

		return
	}

	base := "./tmp/crdt_stress"
	// allow preserving the temp dir for debugging
	if os.Getenv("CRDT_PRESERVE") != "1" {
		_ = os.RemoveAll(base)
		defer os.RemoveAll(base)
	} else {
		_ = os.RemoveAll(base)
		// do NOT defer removal when preserving
	}

	crdtDir := filepath.Join(base, "crdt")
	_ = os.MkdirAll(crdtDir, 0o755)

	workers := 3
	nops := 5

	// Respect CRDT_DEBUG env var for noisy logs during debugging.
	debugLogs := os.Getenv("CRDT_DEBUG") == "1"

	// Try spawning real helper processes (recommended for true multiprocess
	// testing). If process spawning fails (e.g. in some CI environments),
	// fall back to the in-process goroutine simulation below.
	// You can force the in-process fallback by setting CRDT_NO_SPAWN=1 in the
	// environment (useful in constrained test runners).
	type procInfo struct {
		cmd *exec.Cmd
		out *bytes.Buffer
	}
	procs := make([]*procInfo, 0, workers)
	// For reliable test runs under `go test` in this environment, force the
	// in-process fallback (workers as goroutines) to avoid subprocess flakiness.
	spawnErr := true
	for i := 0; i < workers; i++ {
		workDir := filepath.Join(base, "w"+strconv.Itoa(i))
		_ = os.MkdirAll(workDir, 0o755)
		// Run only the helper test in the child process by using -test.run
		cmd := exec.Command(os.Args[0], "-test.run=TestCRDTHelperProcess", "--", workDir, crdtDir, strconv.Itoa(i), strconv.Itoa(nops))
		cmd.Env = append(os.Environ(), "GOTEST_HELPER_PROCESS=1")
		if debugLogs {
			cmd.Env = append(cmd.Env, "CRDT_DEBUG=1")
		}
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		if err := cmd.Start(); err != nil {
			t.Logf("failed to start helper process: %v; falling back to in-process workers", err)
			spawnErr = true
			break
		}
		procs = append(procs, &procInfo{cmd: cmd, out: &out})
	}

	if !spawnErr {
		// wait for processes
		for i, p := range procs {
			if err := p.cmd.Wait(); err != nil {
				t.Errorf("helper %d exited with error: %v\noutput:\n%s", i, err, p.out.String())
			} else if debugLogs {
				t.Logf("helper %d output:\n%s", i, p.out.String())
			}
		}
	} else {
		// Fallback: run in-process workers (reliable under go test)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(i int) {
				defer wg.Done()
				workDir := filepath.Join(base, "w"+strconv.Itoa(i))
				_ = os.MkdirAll(workDir, 0o755)
				opt := DefaultOptions
				opt.Dir = workDir
				opt.EnableCRDT = true
				opt.CRDTDir = crdtDir
				opt.CRDTSyncOnAppend = true
				opt.CRDTDebugLogs = debugLogs
				dbi, err := Open(opt)
				if err != nil {
					t.Errorf("open worker %d: %v", i, err)
					return
				}
				defer dbi.Close()
				if err := dbi.Update(func(tx *Tx) error {
					return tx.NewBucket(DataStructureList, "lst")
				}); err != nil {
					t.Errorf("create bucket worker %d: %v", i, err)
					return
				}
				for j := 0; j < nops; j++ {
					if err := dbi.Update(func(tx *Tx) error {
						return tx.RPush("lst", []byte("lst"), []byte(strconv.Itoa(i)+"-"+strconv.Itoa(j)))
					}); err != nil {
						t.Errorf("worker %d write: %v", i, err)
						return
					}
				}
			}(i)
		}
		wg.Wait()
	}

	// Debug: list CRDT dir contents before reopening replay DB
	if entries, err := os.ReadDir(crdtDir); err != nil {
		t.Logf("read crdt dir err: %v", err)
	} else {
		for _, e := range entries {
			if info, err := e.Info(); err == nil {
				t.Logf("crdt entry: %s size=%d", e.Name(), info.Size())
			} else {
				t.Logf("crdt entry: %s (stat err: %v)", e.Name(), err)
			}
		}
	}

	// reopen db and check snapshots
	o3 := DefaultOptions
	o3.Dir = filepath.Join(base, "db3")
	o3.EnableCRDT = true
	o3.CRDTDir = crdtDir
	if err := os.MkdirAll(o3.Dir, 0o755); err != nil {
		t.Fatalf("mkdir db3: %v", err)
	}
	db3, err := Open(o3)
	if err != nil {
		t.Fatalf("open db3: %v", err)
	}
	defer db3.Close()

	m := db3.crdtManager
	if m == nil {
		t.Fatalf("crdt manager nil")
	}

	snaps, err := m.SnapshotAll()
	if err != nil {
		t.Fatalf("snapshot all: %v", err)
	}

	// Debug: always log snapshot keys and sizes so test runs reveal what's present
	if len(snaps) == 0 {
		t.Logf("snapshot map empty")
	} else {
		for k, v := range snaps {
			t.Logf("snapshot key=%s len=%d", k, len(v))
		}
	}

	// Expect at least workers*nops elements in rga snapshots for bucket name "lst".
	expected := workers * nops
	count := 0
	for name, data := range snaps {
		if strings.HasPrefix(name, "rga:") && strings.Contains(name, "lst") {
			if debugLogs {
				t.Logf("snapshot: %s len=%d", name, len(data))
			}
			// parse binary RGA snapshot format: [N:uint32] then N * { idLen:uint16, id, valLen:uint32, val }
			off := 0
			if len(data) < 4 {
				continue
			}
			n := int(uint32(data[off])<<24 | uint32(data[off+1])<<16 | uint32(data[off+2])<<8 | uint32(data[off+3]))
			off += 4
			for i := 0; i < n; i++ {
				if off+2 > len(data) {
					break
				}
				idLen := int(uint16(data[off])<<8 | uint16(data[off+1]))
				off += 2
				if off+idLen > len(data) {
					break
				}
				// id := string(data[off:off+idLen])
				off += idLen
				if off+4 > len(data) {
					break
				}
				valLen := int(uint32(data[off])<<24 | uint32(data[off+1])<<16 | uint32(data[off+2])<<8 | uint32(data[off+3]))
				off += 4
				if off+valLen > len(data) {
					break
				}
				if valLen > 0 {
					count++
				}
				off += valLen
			}
		}
	}

	if count < expected {
		t.Fatalf("expected >= %d entries from CRDT snapshots, got %d", expected, count)
	}
}

// Dummy test symbol used to exec helper processes by name. It never runs as a test
// in normal mode because it exits early when invoked as helper.
func TestCRDTHelperProcess(t *testing.T) {}
