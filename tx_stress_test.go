package bmdb

import (
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTx_MultithreadedStress(t *testing.T) {
	timeout := 300 * time.Second
	if v := os.Getenv("STRESS_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			timeout = d
		}
	}

	// prepare log file (can be overridden with STRESS_LOG_FILE env)
	logFilePath := os.Getenv("STRESS_LOG_FILE")
	if logFilePath == "" {
		logFilePath = "/tmp/bmdb-stress.log"
	}
	lf, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("failed to open log file %s: %v", logFilePath, err)
	}
	// ensure we flush/close at the end
	defer lf.Close()
	logger := log.New(io.MultiWriter(os.Stderr, lf), "stress: ", log.LstdFlags)
	// write an initial marker so the log file is not empty even if test hangs
	logger.Printf("log initialized: %s", logFilePath)
	if _, err := lf.WriteString("initialized\n"); err == nil {
		_ = lf.Sync()
	}

	done := make(chan struct{})
	go func() {
		withDefaultDB(t, func(t *testing.T, db *DB) {
			bucket := "stress_bucket"
			txCreateBucket(t, db, DataStructureBTree, bucket, nil)
			var wg sync.WaitGroup
			threadCount := 16

			// Allow overriding ops per thread via env for easier control in multiprocess mode
			opsPerThread := 1000
			if v := os.Getenv("STRESS_OPS_PER_THREAD"); v != "" {
				if n, err := strconv.Atoi(v); err == nil {
					opsPerThread = n
				}
			}

			var started int64
			var committed int64
			var failed int64

			// status printer
			stop := make(chan struct{})
			logger.Printf("stress test starting: threads=%d opsPerThread=%d\n", threadCount, opsPerThread)
			go func() {
				ticker := time.NewTicker(1 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-ticker.C:
						s := atomic.LoadInt64(&started)
						c := atomic.LoadInt64(&committed)
						f := atomic.LoadInt64(&failed)
						logger.Printf("stress status: started=%d committed=%d failed=%d\n", s, c, f)
					case <-stop:
						logger.Printf("stress test stopping: started=%d committed=%d failed=%d\n", atomic.LoadInt64(&started), atomic.LoadInt64(&committed), atomic.LoadInt64(&failed))
						return
					}
				}
			}()

			for i := 0; i < threadCount; i++ {
				wg.Add(1)
				go func(threadID int) {
					defer wg.Done()
					for j := 0; j < opsPerThread; j++ {
						atomic.AddInt64(&started, 1)
						tx, err := db.Begin(true)
						if err != nil {
							atomic.AddInt64(&failed, 1)
							t.Errorf("Begin failed: %v", err)
							return
						}
						key := []byte(fmt.Sprintf("key_%d_%d", threadID, j))
						val := []byte(fmt.Sprintf("val_%d_%d", threadID, j))
						if err := tx.Put(bucket, key, val, Persistent); err != nil {
							atomic.AddInt64(&failed, 1)
							t.Errorf("Put failed: %v", err)
							_ = tx.Rollback()
							continue
						}
						if err := tx.Commit(); err != nil {
							atomic.AddInt64(&failed, 1)
							t.Errorf("Commit failed: %v", err)
							continue
						}
						atomic.AddInt64(&committed, 1)
					}
				}(i)
			}
			wg.Wait()
			close(stop)
			logger.Printf("stress test finished: started=%d committed=%d failed=%d\n", atomic.LoadInt64(&started), atomic.LoadInt64(&committed), atomic.LoadInt64(&failed))
		})
		close(done)
	}()

	select {
	case <-done:
		// finished
	case <-time.After(timeout):
		// write stack dump to log
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		logger.Printf("TestTx_MultithreadedStress timed out after %v\n--- STACK DUMP ---\n%s\n--- END STACK DUMP ---\n", timeout, string(buf[:n]))
		t.Fatalf("TestTx_MultithreadedStress timed out after %v (logs: %s)", timeout, logFilePath)
	}
}

func TestTx_MultiprocessStress(t *testing.T) {
	// This test launches multiple processes running the same binary with a stress flag
	processCount := 8
	timeout := 300 * time.Second
	if v := os.Getenv("STRESS_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			timeout = d
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < processCount; i++ {
		wg.Add(1)
		cmd := exec.Command("go", "test", "-run", "TestTx_MultithreadedStress")
		env := os.Environ()
		env = append(env, "STRESS_PROCESS_ID="+strconv.Itoa(i))
		env = append(env, "STRESS_OPS_PER_THREAD=500")
		env = append(env, "STRESS_TIMEOUT="+timeout.String())
		// pass through log file path or default
		lfPath := os.Getenv("STRESS_LOG_FILE")
		if lfPath == "" {
			lfPath = "/tmp/bmdb-stress.log"
		}
		env = append(env, "STRESS_LOG_FILE="+lfPath)
		cmd.Env = env
		if err := cmd.Start(); err != nil {
			t.Fatalf("Failed to start process: %v", err)
		}
		go func(cmd *exec.Cmd) {
			defer wg.Done()
			_ = cmd.Wait()
		}(cmd)
	}
	// Wait for all processes to finish or timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// finished
	case <-time.After(timeout):
		t.Fatalf("TestTx_MultiprocessStress timed out after %v", timeout)
	}
}
