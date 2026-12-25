package state

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Record is an opaque row committed in the same batch as the state, in a
// namespace the state itself never uses. The dev chain keeps its history in
// records, so a block and the state it produced are stored together or not at
// all.
type Record struct {
	Key   string
	Value []byte
}

const recordPrefix = "x/"

// Persistent reports whether commits are written to disk.
func (s *StateDB) Persistent() bool {
	_, ok := s.backend.(*PebbleBackend)
	return ok
}

// Record returns a committed record. Only persistent backends hold any.
func (s *StateDB) Record(key string) ([]byte, bool, error) {
	b, ok := s.backend.(*PebbleBackend)
	if !ok {
		return nil, false, nil
	}
	return b.get([]byte(recordPrefix + key))
}

// Records calls fn for each committed record whose key starts with prefix, in
// key order. val is only valid during the call.
func (s *StateDB) Records(prefix string, fn func(key string, val []byte) error) error {
	b, ok := s.backend.(*PebbleBackend)
	if !ok {
		return nil
	}
	if b.closed {
		return ErrClosed
	}
	full := recordPrefix + prefix
	iter, err := b.db.NewIter(&pebble.IterOptions{LowerBound: []byte(full)})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		k := string(iter.Key())
		if !strings.HasPrefix(k, full) {
			break
		}
		if err := fn(k[len(recordPrefix):], iter.Value()); err != nil {
			_ = iter.Close()
			return err
		}
	}
	return iter.Close()
}

// HasCommittedState reports whether the backend holds state from a commit.
func (s *StateDB) HasCommittedState() (bool, error) {
	_, ok, err := s.backend.loadGlobals()
	return ok, err
}

// ProbeDir inspects a data directory without modifying it: hasData reports
// whether it holds a database with any row, and record is the value of the
// record key, or nil. A missing directory, or one without a database, holds
// nothing. It fails if another process has the database open.
func ProbeDir(dir, key string) (hasData bool, record []byte, err error) {
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return false, nil, nil
	}
	desc, err := pebble.Peek(dir, vfs.Default)
	if err != nil {
		return false, nil, fmt.Errorf("state: inspect %q: %w", dir, err)
	}
	if !desc.Exists {
		return false, nil, nil
	}
	db, err := pebble.Open(dir, &pebble.Options{
		ReadOnly: true, FormatMajorVersion: desc.FormatMajorVersion, Logger: quietLogger{},
	})
	if err != nil {
		return false, nil, fmt.Errorf("state: open pebble %q (is another node using it?): %w", dir, err)
	}
	defer func() {
		if cerr := db.Close(); err == nil {
			err = cerr
		}
	}()
	iter, err := db.NewIter(nil)
	if err != nil {
		return false, nil, err
	}
	hasData = iter.First()
	if err := iter.Close(); err != nil {
		return false, nil, err
	}
	val, closer, err := db.Get([]byte(recordPrefix + key))
	if errors.Is(err, pebble.ErrNotFound) {
		return hasData, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	record = append([]byte{}, val...)
	return hasData, record, closer.Close()
}

// quietLogger drops the probe's WAL replay notes; the real open logs them.
type quietLogger struct{}

func (quietLogger) Infof(string, ...any)              {}
func (quietLogger) Fatalf(format string, args ...any) { pebble.DefaultLogger.Fatalf(format, args...) }
