package table

import (
	"context"
	"errors"
	"fmt"
	"path"

	"github.com/kelindar/table/internal/codec"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/wal"
)

const maxGroupWrites = 32

type stagedWrite struct {
	queued
	payload []byte
}

type writeGroup struct {
	done chan struct{}
	err  error
}

// Writers may take the command lock or inherit it from a staged group.
// An unbuffered handoff cannot strand a group if the receiver cancels.
func (t *Table) lockWriter(ctx context.Context) error {
	if t.handoff == nil {
		return t.commandMu.Acquire(ctx)
	}
	select {
	case t.commandMu <- struct{}{}:
		return nil
	default:
	}
	t.waiting.Add(1)
	defer t.waiting.Add(-1)
	select {
	case t.commandMu <- struct{}{}:
	case <-t.handoff:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// commitGroup runs under commandMu. Readers keep the previous view during
// sync. Only a successful sync publishes rows and schedules uploads.
func (t *Table) commitGroup() {
	g := t.group
	if g == nil {
		return
	}
	g.err = t.wal.Commit()
	if g.err == nil {
		t.publish(t.staged)
	} else {
		t.lastError = g.err
		var size int64
		for i := range t.staged {
			size += t.staged[i].size
		}
		t.store.releasePending(len(t.staged), size)
	}
	clear(t.staged)
	t.staged = t.staged[:0]
	t.group = nil
	close(g.done)
}

// A merged log can exceed the pending budget even when each original
// writer respected it. Drain a full queue before admitting the next record.
// The candidate has no workers yet. Leave the WAL untouched until the whole
// replay succeeds so a failed open can retry against the durable stamps.
func (t *Table) replayWAL(ctx context.Context) error {
	return t.wal.Replay(ctx, func(pos wal.Position, payload []byte) error {
		err := t.replay(pos, payload)
		if t.pending == 0 || !errors.Is(err, ErrBackpressure) {
			return err
		}
		if err := t.prepareBatches(); err != nil {
			return err
		}
		for _, b := range t.batches {
			if err := t.store.storage.Write(ctx, b.key, b.data); err != nil {
				return fmt.Errorf("table: drain WAL: %w", err)
			}
			t.known[path.Base(b.key)] = segmentState{generation: t.generation}
		}
		t.store.releasePending(t.pending, t.pendingBytes)
		t.batches, t.pending, t.pendingBytes = nil, 0, 0
		return t.replay(pos, payload)
	})
}

// replay applies one persisted mutation before the table is registered.
func (t *Table) replay(pos wal.Position, payload []byte) error {
	var m mutation
	if err := codec.Unpack(objectMutation, payload, &m); err != nil {
		return fmt.Errorf("table: decode WAL record: %w", err)
	}
	if !m.Valid(t.fields, t.maxValueBytes()) {
		return fmt.Errorf("table: validate WAL record: %w", ErrInvalidSegment)
	}
	row, changed, err := m.Prepare(t.records[m.ID], t.fields, cacheRows)
	if err != nil || !changed {
		return err
	}
	// Limits can change across restarts. Never install an upload queue
	// that Flush and Close cannot drain.
	if int64(len(payload))+batchOverhead > t.batchLimit() && !segments.Fits(m, t.hash, t.batchLimit()) {
		return fmt.Errorf("table: WAL mutation exceeds the configured segment limit: %w", ErrTooLarge)
	}
	size := int64(len(payload))
	opts := &t.store.options
	if size > opts.MaxPendingBytes {
		return fmt.Errorf("table: WAL record needs %d pending bytes: %w", size, ErrTooLarge)
	}
	if t.pending >= opts.MaxPendingWrites || size > opts.MaxPendingBytes-t.pendingBytes {
		return ErrBackpressure
	}
	if err := t.store.reservePending(1, size); err != nil {
		return err
	}
	t.installRow(m, row)
	t.observe(m.Stamp)
	t.enqueue(queued{Mutation: m, size: size, pos: pos})
	return nil
}

// Each batch and the queue retain append order, but batches finish out of order.
func (t *Table) trimWAL(minBytes int64) error {
	if t.wal == nil || (t.pending > 0 && t.wal.Bytes()-t.pendingBytes < minBytes) {
		return nil
	}
	var keep wal.Position
	if len(t.queue) > 0 {
		keep = t.queue[0].pos
	}
	for _, b := range t.batches {
		if pos := b.items[0].pos; keep.Index == 0 || pos.Index < keep.Index {
			keep = pos
		}
	}
	err := t.wal.Trim(keep, minBytes)
	if err != nil {
		t.lastError = err
	}
	return err
}
