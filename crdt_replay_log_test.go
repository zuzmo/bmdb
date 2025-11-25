package bmdb

import (
	"bytes"
	"log"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Test that when DebugLogs are enabled, CRDT replay emits a skipping message
// for expired keys. We capture log output and assert the message appears.
func TestCRDTReplayEmitsSkipLog(t *testing.T) {
	opts := DefaultOptions
	opts.DebugLogs = true

	// capture logs
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer func() {
		log.SetOutput(old)
	}()

	runBMDBTest(t, &opts, func(t *testing.T, db *DB) {
		bucket := "bucket-log"
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		txPut(t, db, bucket, GetTestBytes(0), GetTestBytes(0), 1, nil, nil)
		txPut(t, db, bucket, GetTestBytes(1), GetTestBytes(1), Persistent, nil, nil)

		// wait for key0 to expire
		waitFor(t, func() bool {
			err := db.View(func(tx *Tx) error {
				_, err := tx.Get(bucket, GetTestBytes(0))
				return err
			})
			return err == ErrKeyNotFound
		}, 2*time.Second)

		require.NoError(t, db.Close())

		// reopen to trigger CRDT replay and logs
		d, err := Open(opts)
		require.NoError(t, err)
		defer d.Close()

		// allow a small margin for async logs
		time.Sleep(100 * time.Millisecond)

		out := buf.String()
		require.Contains(t, out, "crdt: replay skipping kv:set")
	})
}
