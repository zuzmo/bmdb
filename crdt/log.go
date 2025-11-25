package crdt

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
)

// Log represents a simple append-only op log stored on disk. Each record is
// encoded as a 4-byte big-endian length followed by a JSON-encoded Op.
// This format is chosen for simplicity and deterministic replay.
type Log struct {
	path string
	f    *os.File
	w    *bufio.Writer
}

// OpenLog opens (or creates) the log file at dir/name. If syncOnAppend is true
// the file will be fsynced after each append to provide stronger durability.
func OpenLog(dir, name string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := filepath.Join(dir, name)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{path: p, f: f, w: bufio.NewWriter(f)}, nil
}

// Append writes the op to the log and returns the file offset where the record
// starts (the length-prefix position). The write is done using O_APPEND semantics
// of the underlying file descriptor to be safe across processes that append.
func (l *Log) Append(op Op) (int64, error) {
	if l == nil || l.f == nil {
		return 0, fmt.Errorf("log not opened")
	}

	b, err := MarshalOp(op)
	if err != nil {
		return 0, err
	}

	// length prefixed format (4 byte length + compact op encoding)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b)))

	// Because we opened file with O_APPEND, Write will append atomically on POSIX.
	// Use a single Write call to avoid interleaving.
	out := make([]byte, 4+len(b))
	copy(out[0:4], lenBuf[:])
	copy(out[4:], b)

	n, err := l.f.Write(out)
	if err != nil {
		return 0, err
	}
	if n != len(out) {
		return 0, io.ErrShortWrite
	}

	// Flush buffered writer if present so subsequent readers see data.
	if l.w != nil {
		if err := l.w.Flush(); err != nil {
			return 0, err
		}
	}

	// Return the offset of the record's length field by seeking backwards from current
	// end. This is best-effort and works for single-process readers; multi-process
	// consumers must not rely on the numeric offset for ordering beyond sequential
	// replay.
	off, err := l.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	if Debug {
		log.Printf("crdt: appended op type=%s len=%d path=%s", op.Type, len(out), l.path)
	}
	return off - int64(len(out)), nil
}

// Replay reads all ops from the log in order and calls the provided handler for
// each op. The reader starts at the beginning of the file.
func (l *Log) Replay(handler func(Op) error) error {
	if l == nil {
		return fmt.Errorf("log nil")
	}
	// ensure buffered writes are flushed before reading
	if l.w != nil {
		if err := l.w.Flush(); err != nil {
			return err
		}
	}

	// open a separate reader to avoid interfering with append writer state
	rf, err := os.Open(l.path)
	if err != nil {
		return err
	}
	defer rf.Close()

	if Debug {
		log.Printf("crdt: replay start path=%s", l.path)
	}
	for {
		var lenBuf [4]byte
		if _, err := io.ReadFull(rf, lenBuf[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		recLen := int(binary.BigEndian.Uint32(lenBuf[:]))
		data := make([]byte, recLen)
		if _, err := io.ReadFull(rf, data); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		op, err := UnmarshalOp(data)
		if err != nil {
			return err
		}
		if err := handler(op); err != nil {
			return err
		}
	}
}

// Close flushes and closes the log file.
func (l *Log) Close() error {
	if l == nil {
		return nil
	}
	if l.w != nil {
		if err := l.w.Flush(); err != nil {
			return err
		}
	}
	if l.f != nil {
		return l.f.Close()
	}
	return nil
}

// Sync flushes the writer and issues an fsync on the log file.
func (l *Log) Sync() error {
	if l == nil || l.f == nil {
		return fmt.Errorf("log not opened")
	}
	if l.w != nil {
		if err := l.w.Flush(); err != nil {
			return err
		}
	}
	return l.f.Sync()
}
