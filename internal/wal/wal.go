// Package wal stores durable, ordered byte records.
package wal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	tidwallwal "github.com/tidwall/wal"
)

var errWALLocked = errors.New("WAL directory is already open")

// Log stores durable records. Its owner must serialize calls, and Open permits
// one owner per directory until Close or process exit. A nil Log disables persistence.
type Log struct {
	log      *tidwallwal.Log
	lock     *os.File
	base     int64
	end      int64
	closed   bool
	batch    tidwallwal.Batch
	next     uint64
	staged   int64
	writeErr error
}

// OpenFor scopes recovery to one destination. A legacy log has no bucket
// identity, so only a drained one can be safely left behind.
func OpenFor(root, destination, prefix, tableID string) (*Log, error) {
	if root == "" {
		return nil, nil
	}
	if err := checkLegacy(directory(root, prefix, tableID)); err != nil {
		return nil, err
	}
	if prefix != "" {
		return open(scopedDir(root, destination, prefix, tableID))
	}
	// Older clients accepted both spellings for the bucket root.
	if err := checkLegacy(directory(root, ".", tableID)); err != nil {
		return nil, err
	}
	current, err := open(scopedDir(root, destination, "", tableID))
	if err != nil {
		return nil, err
	}
	if err := current.importAlias(scopedDir(root, destination, ".", tableID)); err != nil {
		return nil, errors.Join(err, current.Close())
	}
	return current, nil
}

func checkLegacy(path string) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	old, err := open(path)
	if err != nil {
		return err
	}
	err = old.Replay(context.Background(), func(Position, []byte) error {
		return fmt.Errorf("table: legacy WAL %q has no bucket identity, drain it with the previous release on the original bucket", path)
	})
	return errors.Join(err, old.Close())
}

// Hold both locks until the canonical log is synced. A crash before
// trimming can replay a stamp twice, which mutation replay ignores.
func (w *Log) importAlias(path string) (err error) {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	old, err := open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, old.Close()) }()
	err = old.Replay(context.Background(), func(_ Position, data []byte) error {
		if _, err := w.Stage(data); err != nil {
			return err
		}
		if w.staged >= 1<<20 {
			return w.Commit()
		}
		return nil
	})
	if err != nil || w.next == 0 {
		return err
	}
	if w.staged > 0 {
		if err := w.Commit(); err != nil {
			return err
		}
	}
	return old.Trim(Position{}, 0)
}

func scopedDir(root, destination, prefix, tableID string) string {
	key := sha256.Sum256(fmt.Appendf(nil, "%q %q %q", destination, prefix, tableID))
	return filepath.Join(root, fmt.Sprintf("v2-%x", key))
}

func directory(root, prefix, tableID string) string {
	key := sha256.Sum256([]byte(prefix + "\x00" + tableID))
	return filepath.Join(root, fmt.Sprintf("%x", key))
}

// Open opens a legacy, unscoped log.
// An empty root disables persistence.
func Open(root, prefix, tableID string) (*Log, error) {
	if root == "" {
		return nil, nil
	}
	return open(directory(root, prefix, tableID))
}

func open(path string) (*Log, error) {
	if err := os.MkdirAll(path, 0o750); err != nil {
		return nil, fmt.Errorf("table: create WAL directory: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(path, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("table: open WAL lock: %w", err)
	}
	if err := lockWAL(lock); err != nil {
		closeErr := lock.Close()
		return nil, errors.Join(fmt.Errorf("table: lock WAL directory: %w", err), closeErr)
	}
	fail := func(err error) (*Log, error) {
		return nil, errors.Join(err, releaseWALLock(lock))
	}
	if err := recoverTail(path); err != nil {
		return fail(fmt.Errorf("table: recover WAL: %w", err))
	}
	log, err := tidwallwal.Open(path, &tidwallwal.Options{
		AllowEmpty: true,
		NoCopy:     true,
		DirPerms:   0o750,
		FilePerms:  0o600,
	})
	if err != nil {
		return fail(fmt.Errorf("table: open WAL: %w", err))
	}
	return &Log{log: log, lock: lock}, nil
}

// Position identifies the start of a record within this open log.
type Position struct {
	Index  uint64
	offset int64
}

// Bytes includes staged records so admission cannot overfill a group.
func (w *Log) Bytes() int64 { return w.end + w.staged - w.base }

// Append synchronously persists one record.
func (w *Log) Append(payload []byte) (Position, error) {
	if w == nil {
		return Position{}, nil
	}
	pos, err := w.Stage(payload)
	if err != nil {
		return Position{}, err
	}
	if err := w.Commit(); err != nil {
		return Position{}, err
	}
	return pos, nil
}

// Stage copies one independently replayable record into the current group.
// The owner must serialize staging through Commit.
func (w *Log) Stage(payload []byte) (Position, error) {
	switch {
	case w.closed:
		return Position{}, tidwallwal.ErrClosed
	case w.writeErr != nil:
		return Position{}, w.writeErr
	case w.next == 0:
		last, err := w.log.LastIndex()
		if err != nil {
			return Position{}, fmt.Errorf("table: read WAL index: %w", err)
		}
		w.next = last + 1
	}
	pos := Position{w.next, w.end + w.staged}
	w.batch.Write(w.next, payload)
	w.next++
	w.staged += int64(len(payload))
	return pos, nil
}

// Commit syncs all staged records. After an I/O error only reopening the
// log can establish which records made it to disk.
func (w *Log) Commit() error {
	if err := w.log.WriteBatch(&w.batch); err != nil {
		w.staged = 0
		w.writeErr = fmt.Errorf("table: append WAL: %w", err)
		return w.writeErr
	}
	w.end += w.staged
	w.staged = 0
	return nil
}

// Replay delivers records in append order. It stops
// at the first error or cancellation; already delivered records are not undone.
// The callback borrows read-only bytes until it returns. It must copy them
// for retention and must not call methods on this log.
func (w *Log) Replay(ctx context.Context, apply func(Position, []byte) error) error {
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case w == nil:
		return nil
	case w.closed:
		return tidwallwal.ErrClosed
	}
	first, err := w.log.FirstIndex()
	if err != nil {
		return fmt.Errorf("table: read WAL first index: %w", err)
	}
	last, err := w.log.LastIndex()
	switch {
	case err != nil:
		return fmt.Errorf("table: read WAL last index: %w", err)
	case last == 0 || first > last:
		return nil
	}
	offset := w.base
	for index := first; index <= last; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		payload, err := w.log.Read(index)
		if err != nil {
			return fmt.Errorf("table: read WAL record: %w", err)
		}
		if err := apply(Position{index, offset}, payload); err != nil {
			return err
		}
		offset += int64(len(payload))
	}
	w.end = offset
	return nil
}

// Trim removes the prefix before keep once it reaches minBytes.
// A zero position always clears the drained log.
func (w *Log) Trim(keep Position, minBytes int64) error {
	switch {
	case w == nil:
		return nil
	case w.closed:
		return tidwallwal.ErrClosed
	case w.writeErr != nil:
		return w.writeErr
	}
	switch {
	case keep.Index == 0:
		last, err := w.log.LastIndex()
		if err != nil {
			return fmt.Errorf("table: read WAL last index: %w", err)
		}
		keep = Position{last + 1, w.end}
	case keep.offset-w.base < minBytes:
		return nil
	}
	if err := w.log.TruncateFront(keep.Index); err != nil {
		return fmt.Errorf("table: truncate WAL: %w", err)
	}
	w.base = keep.offset
	return nil
}

// Close releases the log and its directory lock. It is safe to repeat.
func (w *Log) Close() error {
	if w == nil || w.closed {
		return nil
	}
	w.closed = true
	closeErr := w.log.Close()
	if closeErr == tidwallwal.ErrClosed {
		closeErr = nil
	}
	return errors.Join(closeErr, releaseWALLock(w.lock))
}

func releaseWALLock(file *os.File) error {
	unlockErr := unlockWAL(file)
	closeErr := file.Close()
	return errors.Join(unlockErr, closeErr)
}

func recoverTail(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	// ReadDir sorts by index. Match tidwall's last START and first END,
	// which replace older segments when the log opens.
	var start, end, tail string
	var startIndex, tailIndex uint64
	var check trimCheck
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || len(name) < 20 {
			continue
		}
		index, err := strconv.ParseUint(name[:20], 10, 64)
		if err != nil || index == 0 {
			continue
		}
		switch name[20:] {
		case "":
			if start != "" && tail == "" {
				check.count = index - startIndex
			}
			tail, tailIndex = name, index
		case ".START":
			check = trimCheck{source: tail, skip: index - tailIndex}
			start, startIndex, tail = name, index, ""
		case ".END":
			if end == "" {
				end = name
			}
		}
	}
	if end != "" {
		if start != "" {
			return tidwallwal.ErrCorrupt
		}
		return recoverSegment(filepath.Join(path, end), trimCheck{})
	}
	if start != "" {
		if err := recoverSegment(filepath.Join(path, start), check); err != nil {
			return err
		}
	}
	if tail == "" {
		return nil
	}
	return recoverSegment(filepath.Join(path, tail), trimCheck{})
}

// A START marker can lose whole records and still pass every checksum.
// Verify it before tidwall deletes the original segment, if still present.
type trimCheck struct {
	source string
	skip   uint64 // records removed from source
	count  uint64 // records before the next segment, zero if unknown
}

// Only an ordinary append tail can be torn. A trim marker must be complete
// and checksummed before it is allowed to replace the original segment.
func recoverSegment(path string, check trimCheck) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	marker := filepath.Ext(path) != ""
	var count uint64
	for offset := 0; offset < len(data); {
		size, n := binary.Uvarint(data[offset:])
		switch {
		case n < 0:
			return tidwallwal.ErrCorrupt
		case n == 0 || size > uint64(len(data)-offset-n):
			if marker || (n > 0 && !codec.Incomplete(codec.MutationKind, data[offset+n:], size)) {
				return tidwallwal.ErrCorrupt
			}
			return truncateSegment(path, offset)
		}
		offset += n
		if marker {
			if err := codec.Validate(codec.MutationKind, data[offset:offset+int(size)]); err != nil {
				return err
			}
		}
		offset += int(size)
		count++
	}
	if check.count != 0 && count != check.count {
		return tidwallwal.ErrCorrupt
	}
	if check.source == "" {
		return nil
	}
	source, err := os.ReadFile(filepath.Join(filepath.Dir(path), check.source))
	if err != nil {
		return err
	}
	for range check.skip {
		size, n := binary.Uvarint(source)
		if n <= 0 || size > uint64(len(source)-n) {
			return tidwallwal.ErrCorrupt
		}
		source = source[n+int(size):]
	}
	if !bytes.Equal(source, data) {
		return tidwallwal.ErrCorrupt
	}
	return nil
}

func truncateSegment(path string, size int) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err := file.Truncate(int64(size)); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}
