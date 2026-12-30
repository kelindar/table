package table

import (
	"context"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/kelindar/table/internal/identity"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

func (t *Table) prepare(items []queued, size int64) (*batch, error) {
	newID := identity.New
	if t.store.newSegmentID != nil {
		newID = t.store.newSegmentID
	}
	id, err := newID()
	if err != nil {
		return nil, err
	}
	seg := segmentOf[queued]{ID: id, SchemaHash: t.hash, Mutations: items}
	var data []byte
	if encode := t.store.encodeSegment; encode != nil {
		data, err = encode(seg)
	} else {
		data, err = seg.Encode(size)
	}
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) > t.batchLimit():
		return nil, ErrTooLarge
	}
	return &batch{key: path.Join(t.key("segments"), id+".bin"), data: data, items: items, size: size}, nil
}

// Publish the new batches together. On failure, the original queue stays
// intact for retry and no prefix is uploaded twice.
func (t *Table) prepareBatches() error {
	batches := t.batches
	limit := t.batchLimit()
	maxItems := len(t.queue)
	for items := t.queue; len(items) > 0; {
		end, size := segments.Prefix(min(len(items), maxItems), limit, func(i int) int64 { return items[i].size })
		b, err := t.prepare(items[:end:end], size)
		if err != nil {
			// A segment can exceed the estimate. Retry with smaller groups.
			if end > 1 && errors.Is(err, ErrTooLarge) {
				maxItems = end / 2
				continue
			}
			clear(t.batches[len(t.batches):cap(t.batches)])
			return err
		}
		b.index = len(batches)
		batches = append(batches, b)
		items = items[end:]
	}
	t.batches = batches
	t.queue = nil
	t.queueBytes = 0
	return nil
}

func (t *Table) batchLimit() int64 {
	return min(t.store.options.MaxBatchBytes, t.store.options.MaxObjectBytes)
}

// Only Mutation is exported so segment encoding skips local queue metadata.
type queued struct {
	Mutation mutation
	pos      wal.Position
	done     chan struct{}
	size     int64
}

type batch struct {
	key     string // key and data are immutable after preparation.
	data    []byte
	items   []queued
	size    int64 // total bytes reserved by the queued mutations
	index   int
	running bool
	attempt int
	budget  time.Duration
	retryAt time.Time
}

func (t *Table) start() {
	if t.commandMu == nil {
		t.commandMu = wait.NewGate()
	}
	t.storageGate = wait.NewGate()
	// Keep the immediate sweep scheduled by a release observed during load.
	if t.released == 0 {
		t.sweepAt = time.Now().Add(time.Hour)
	}
	if t.store.options.WALDir != "" {
		t.handoff = make(chan struct{})
	}
	if t.pending > 0 {
		t.post(func() { t.schedule(0) })
	}
}

// call runs synchronously so short commands need no task or completion allocation.
func (t *Table) call(ctx context.Context, action func() error) error {
	if err := t.commandMu.Acquire(ctx); err != nil {
		return err
	}
	defer t.commandMu.Unlock()
	if t.store.ctx.Err() != nil {
		return ErrClosed
	}
	return action()
}

// post isolates background callback panics, including those from timer goroutines.
func (t *Table) post(action func()) {
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	if t.store.ctx.Err() != nil {
		return
	}
	defer func() {
		if v := recover(); v != nil {
			t.lastError = fmt.Errorf("table: background panic: %v", v)
			if t.pending > 0 {
				t.schedule(upload.Delay(0))
			}
		}
	}()
	action()
}

// run serializes storage separately from commands; waiting honors cancellation.
func (t *Table) run(ctx context.Context, action func(context.Context) error) error {
	// Close takes this gate for final compaction before canceling the store.
	if err := t.storageGate.Acquire(ctx); err != nil {
		return err
	}
	defer t.storageGate.Unlock()
	if err := t.store.ctx.Err(); err != nil {
		return err
	}
	return action(ctx)
}

func (t *Table) schedule(delay time.Duration) {
	at := time.Now().Add(delay)
	if !t.flushAt.IsZero() && !at.Before(t.flushAt) {
		return
	}
	t.flushAt = at
	if t.timer != nil {
		t.timer.Reset(delay)
		return
	}
	t.timer = time.AfterFunc(delay, func() {
		t.post(func() {
			// An earlier callback may have been waiting for the command
			// lock while Flush consumed its deadline and a writer reset it.
			if !t.flushAt.IsZero() && time.Until(t.flushAt) <= 0 {
				if err := t.flushQueued(); err != nil {
					t.lastError = fmt.Errorf("table: prepare upload: %w", err)
				}
			}
		})
	})
}

func (t *Table) stopFlush() {
	if !t.flushAt.IsZero() {
		t.timer.Stop()
		t.flushAt = time.Time{}
	}
}

// flushQueued submits eligible batches under the command lock.
func (t *Table) flushQueued() error {
	t.stopFlush()
	var err error
	if len(t.queue) > 0 {
		if err = t.prepareBatches(); err != nil {
			t.schedule(upload.Delay(0))
		}
	}
	for _, b := range t.batches {
		if b.running {
			continue
		}
		if delay := time.Until(b.retryAt); delay > 0 {
			t.schedule(delay)
			continue
		}
		t.submit(b)
	}
	return err
}

func (t *Table) submit(b *batch) {
	long := b.budget > storageAttemptTimeout
	if long && !tryLong(&t.store.longUploads, maxUploads) {
		b.retryAt = time.Now().Add(upload.Delay(b.attempt))
		t.schedule(time.Until(b.retryAt))
		return
	}
	b.running = t.store.uploads.TryEnqueue(func() {
		err := t.upload(t.store.ctx, b)
		if long {
			t.store.longUploads.Add(-1)
		}
		t.post(func() { t.finish(b, err) })
	})
	if !b.running {
		if long {
			t.store.longUploads.Add(-1)
		}
		t.schedule(upload.Delay(0))
	}
}

// Treat a storage panic like a failed attempt so the batch can retry.
func (t *Table) upload(ctx context.Context, b *batch) (err error) {
	defer store.Recover(&err)
	return backgroundAttempt(ctx, &b.budget, storageAttemptTimeout, func(attempt context.Context) error {
		return t.store.storage.Write(attempt, b.key, b.data)
	})
}

func (t *Table) finish(b *batch, err error) {
	b.running = false
	if err != nil {
		t.lastError = fmt.Errorf("table: upload %q: %w", b.key, err)
		delay := upload.Delay(b.attempt)
		b.attempt = min(b.attempt+1, 7)
		b.retryAt = time.Now().Add(delay)
		t.schedule(delay)
		return
	}
	t.mu.Lock()
	t.known[path.Base(b.key)] = segmentState{generation: t.generation}
	t.mu.Unlock()
	t.pending -= len(b.items)
	t.pendingBytes -= b.size
	t.store.releasePending(len(b.items), b.size)
	last := t.batches[len(t.batches)-1]
	t.batches[b.index] = last
	last.index = b.index
	t.batches[len(t.batches)-1] = nil
	t.batches = t.batches[:len(t.batches)-1]
	// Truncating rewrites the retained part of the segment. Batch small prefixes.
	if err := t.trimWAL(4 << 20); err != nil {
		t.lastError = err
	}
	for _, item := range b.items {
		if item.done != nil {
			close(item.done)
		}
	}
	clear(b.items)
}
