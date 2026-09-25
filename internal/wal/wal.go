// Package wal stores durable, ordered byte records.
package wal

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	tidwallwal "github.com/tidwall/wal"
)

// Log serializes access to a durable log. A nil Log disables persistence.
type Log struct {
	mu  sync.Mutex
	log *tidwallwal.Log
}

// Open uses a stable directory derived from prefix and tableID. An empty root disables persistence.
func Open(root, prefix, tableID string) (*Log, error) {
	if root == "" {
		return nil, nil
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("table: create WAL directory: %w", err)
	}
	key := sha256.Sum256([]byte(prefix + "\x00" + tableID))
	path := filepath.Join(root, fmt.Sprintf("%x", key[:]))
	log, err := tidwallwal.Open(path, &tidwallwal.Options{
		AllowEmpty: true,
		DirPerms:   0o750,
		FilePerms:  0o600,
	})
	if err != nil {
		return nil, fmt.Errorf("table: open WAL: %w", err)
	}
	return &Log{log: log}, nil
}

// Append synchronously persists payload. It does not retain the caller's slice.
func (w *Log) Append(payload []byte) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	last, err := w.log.LastIndex()
	if err != nil {
		return fmt.Errorf("table: read WAL index: %w", err)
	}
	if err := w.log.Write(last+1, payload); err != nil {
		return fmt.Errorf("table: append WAL: %w", err)
	}
	return nil
}

// Replayer applies a record. The bytes are owned by the receiver.
// Replay must not call methods on the log being replayed.
type Replayer interface {
	Replay([]byte) error
}

// Replay delivers records in append order while holding the log lock. It stops
// at the first error or cancellation; already delivered records are not undone.
func (w *Log) Replay(ctx context.Context, target Replayer) error {
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case w == nil:
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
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
		if err := target.Replay(payload); err != nil {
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
	w.mu.Lock()
	defer w.mu.Unlock()
	last, err := w.log.LastIndex()
	if err != nil {
		return fmt.Errorf("table: read WAL last index: %w", err)
	}
	if err := w.log.TruncateFront(last + 1); err != nil {
		return fmt.Errorf("table: truncate WAL: %w", err)
	}
	return nil
}

// Close releases the log and is safe to repeat.
func (w *Log) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.log.Close(); err != nil && err != tidwallwal.ErrClosed {
		return err
	}
	return nil
}
