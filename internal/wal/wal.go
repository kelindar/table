// Package wal stores durable, ordered byte records.
package wal

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/kelindar/table/internal/codec"
	tidwallwal "github.com/tidwall/wal"
)

var errWALLocked = errors.New("WAL directory is already open")

// Log stores durable records. Its owner must serialize calls, and Open permits
// one owner per directory until Close or process exit. A nil Log disables persistence.
type Log struct {
	log    *tidwallwal.Log
	lock   *os.File
	closed bool
}

// Open locks the stable directory derived from prefix and tableID until Close.
// An empty root disables persistence.
func Open(root, prefix, tableID string) (*Log, error) {
	if root == "" {
		return nil, nil
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("table: create WAL directory: %w", err)
	}
	key := sha256.Sum256([]byte(prefix + "\x00" + tableID))
	path := filepath.Join(root, fmt.Sprintf("%x", key[:]))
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
		DirPerms:   0o750,
		FilePerms:  0o600,
	})
	if err != nil {
		return fail(fmt.Errorf("table: open WAL: %w", err))
	}
	return &Log{log: log, lock: lock}, nil
}

// Append synchronously persists payload. It does not retain the caller's slice.
func (w *Log) Append(payload []byte) error {
	if w == nil {
		return nil
	}
	if w.closed {
		return tidwallwal.ErrClosed
	}
	last, err := w.log.LastIndex()
	if err != nil {
		return fmt.Errorf("table: read WAL index: %w", err)
	}
	if err := w.log.Write(last+1, payload); err != nil {
		return fmt.Errorf("table: append WAL: %w", err)
	}
	return nil
}

// Replay delivers records in append order. It stops
// at the first error or cancellation; already delivered records are not undone.
// The callback owns the bytes and must not call methods on this log.
func (w *Log) Replay(ctx context.Context, apply func([]byte) error) error {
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
	for index := first; index <= last; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		payload, err := w.log.Read(index)
		if err != nil {
			return fmt.Errorf("table: read WAL record: %w", err)
		}
		if err := apply(payload); err != nil {
			return err
		}
	}
	return nil
}

// Reset removes all records. Call only after remote durability is confirmed.
func (w *Log) Reset() error {
	if w == nil {
		return nil
	}
	if w.closed {
		return tidwallwal.ErrClosed
	}
	last, err := w.log.LastIndex()
	if err != nil {
		return fmt.Errorf("table: read WAL last index: %w", err)
	}
	if err := w.log.TruncateFront(last + 1); err != nil {
		return fmt.Errorf("table: truncate WAL: %w", err)
	}
	return nil
}

// Close releases the log and its directory lock. It is safe to repeat.
func (w *Log) Close() error {
	if w == nil {
		return nil
	}
	if w.closed {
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
	var segments []os.DirEntry
	start, end := -1, -1
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || len(name) < 20 {
			continue
		}
		index, err := strconv.ParseUint(name[:20], 10, 64)
		if err != nil || index == 0 {
			continue
		}
		isStart := len(name) == 26 && strings.HasSuffix(name, ".START")
		isEnd := len(name) == 24 && strings.HasSuffix(name, ".END")
		if len(name) != 20 && !isStart && !isEnd {
			continue
		}
		if isStart {
			start = len(segments)
		}
		if isEnd && end == -1 {
			end = len(segments)
		}
		segments = append(segments, entry)
	}
	if len(segments) == 0 {
		return nil
	}
	if start != -1 && end != -1 {
		return tidwallwal.ErrCorrupt
	}
	if start != -1 || end != -1 {
		marker := start
		if end != -1 {
			marker = end
		}
		incomplete, err := inspectSegment(filepath.Join(path, segments[marker].Name()))
		if err != nil {
			return err
		}
		if incomplete != -1 {
			return tidwallwal.ErrCorrupt
		}
		if end != -1 {
			return nil
		}
	}
	last := segments[len(segments)-1].Name()
	if strings.HasSuffix(last, ".START") {
		return nil
	}
	return recoverSegment(filepath.Join(path, last))
}

func recoverSegment(path string) error {
	incomplete, err := inspectSegment(path)
	if err != nil || incomplete == -1 {
		return err
	}
	return truncateSegment(path, incomplete)
}

func inspectSegment(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return -1, err
	}
	for offset := 0; offset < len(data); {
		size, n := binary.Uvarint(data[offset:])
		switch {
		case n == 0:
			return offset, nil
		case n < 0:
			return -1, tidwallwal.ErrCorrupt
		case size > uint64(len(data)-offset-n):
			partial := data[offset+n:]
			if !codec.Incomplete(codec.MutationKind, partial, size) {
				return -1, tidwallwal.ErrCorrupt
			}
			return offset, nil
		default:
			offset += n + int(size)
		}
	}
	return -1, nil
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
