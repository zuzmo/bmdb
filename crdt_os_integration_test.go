package bmdb

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// This test performs a true OS-process multiprocess integration run by
// invoking the helper-like tool in separate processes. It's intentionally
// guarded by the RUN_CRDT_OS env var so CI or local runs can opt-in.
func TestCRDTOSIntegration(t *testing.T) {
	if os.Getenv("RUN_CRDT_OS") != "1" {
		t.Skip("skipping OS-process CRDT integration; set RUN_CRDT_OS=1 to run")
	}

	base := "./tmp/crdt_os"
	_ = os.RemoveAll(base)
	defer os.RemoveAll(base)

	crdtDir := filepath.Join(base, "crdt")
	if err := os.MkdirAll(crdtDir, 0o755); err != nil {
		t.Fatalf("mkdir crdt: %v", err)
	}

	workers := 3
	nops := 5

	procs := make([]*exec.Cmd, 0, workers)
	for i := 0; i < workers; i++ {
		wdir := filepath.Join(base, "w"+strconv.Itoa(i))
		_ = os.MkdirAll(wdir, 0o755)
		cmd := exec.Command("go", "run", "-tags", "tools", "./tools/run_helper_like.go", "-base", wdir, "-crdt", crdtDir)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("start helper %d: %v", i, err)
		}
		procs = append(procs, cmd)
	}

	// wait helpers
	for i, c := range procs {
		if err := c.Wait(); err != nil {
			t.Fatalf("helper %d failed: %v", i, err)
		}
	}

	// allow small pause for fsyncs to settle
	time.Sleep(100 * time.Millisecond)

	// run crdt_check tool to validate snapshots
	checkCmd := exec.Command("go", "run", "-tags", "tools", "./tools/crdt_check.go", "-dbdir", filepath.Join(base, "db3"), "-crdtdir", crdtDir, "-expected", strconv.Itoa(workers*nops))
	checkCmd.Stdout = os.Stdout
	checkCmd.Stderr = os.Stderr
	if err := checkCmd.Run(); err != nil {
		t.Fatalf("crdt_check failed: %v", err)
	}
	fmt.Println("OS-process CRDT integration success")
}
