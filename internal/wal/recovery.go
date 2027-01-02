package wal

import (
	"context"
	"errors"
	"fmt"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
)

// Encode sizes a mutation without packing it when persistence is disabled.
// Check exact segment size only for writes near the configured limit.
func (w *Log) Encode(m row.Mutation, hash uint64, limit int64) (payload []byte, size int64, err error) {
	if w == nil {
		size, err = codec.Size(m)
	} else {
		payload, err = codec.Pack(codec.MutationKind, m)
		size = int64(len(payload))
	}
	if err == nil && size+segment.Overhead > limit && !segment.Fits(m, hash, limit) {
		err = store.ErrTooLarge
	}
	return
}

// Recovery validates records using the current limits, which can differ
// from those used by the original writer.
type Recovery struct {
	Fields                      map[string]schema.Definition
	MaxValueBytes               int
	Hash                        uint64
	BatchLimit, MaxPendingBytes int64
}

// Prepare validates a record before looking up its row. Obsolete records
// require no upload and are exempt from the current pending and batch limits.
func (r Recovery) Prepare(payload []byte, record func(string) (codec.Record, error)) (Write, bool, error) {
	var m row.Mutation
	if err := codec.Unpack(codec.MutationKind, payload, &m); err != nil {
		return Write{}, false, fmt.Errorf("table: decode WAL record: %w", err)
	}
	if !m.Valid(r.Fields, r.MaxValueBytes) {
		return Write{}, false, fmt.Errorf("table: validate WAL record: %w", row.ErrInvalidSegment)
	}
	current, err := record(m.ID)
	if err != nil {
		return Write{}, false, err
	}
	data, changed, err := m.Prepare(current, r.Fields, row.CacheRows)
	if err != nil || !changed {
		return Write{}, false, err
	}
	size := int64(len(payload))
	switch {
	case size+segment.Overhead > r.BatchLimit && !segment.Fits(m, r.Hash, r.BatchLimit):
		return Write{}, false, fmt.Errorf("table: WAL mutation exceeds the configured segment limit: %w", store.ErrTooLarge)
	case size > r.MaxPendingBytes:
		return Write{}, false, fmt.Errorf("table: WAL record needs %d pending bytes: %w", size, store.ErrTooLarge)
	}
	return Write{Mutation: m, Payload: data, Size: size}, true, nil
}

// TrimPending keeps the earliest queued or in-flight record. Batches finish
// out of order, but each retains append order internally.
func (w *Log) TrimPending(minBytes, pendingBytes int64, keep Position, batches int, first func(int) Position) error {
	if w == nil || (pendingBytes > 0 && w.Bytes()-pendingBytes < minBytes) {
		return nil
	}
	for i := range batches {
		if pos := first(i); keep.Index == 0 || pos.Index < keep.Index {
			keep = pos
		}
	}
	return w.Trim(keep, minBytes)
}

// Recover replays a merged log that may exceed the current pending budget.
// Drain a full queue before retrying the same record. Leave the WAL intact
// until recovery succeeds so a failed open can retry against durable stamps.
func (w *Log) Recover(ctx context.Context, apply func(Position, []byte) error, drain func(context.Context) error, pending *int, full error) error {
	return w.Replay(ctx, func(pos Position, payload []byte) error {
		err := apply(pos, payload)
		if *pending == 0 || !errors.Is(err, full) {
			return err
		}
		if err := drain(ctx); err != nil {
			return err
		}
		return apply(pos, payload)
	})
}
