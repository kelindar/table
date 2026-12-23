package table

import (
	"context"
	"fmt"
	"path"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/table/internal/upload"
)

func (t *Table) start() {
	t.storageGate = make(chan struct{}, 1)
	t.timer = time.AfterFunc(time.Hour, func() {
		t.post(func() { _ = t.flushQueued() })
	})
	t.timer.Stop()
	t.post(func() {
		if t.pending > 0 {
			t.schedule(0)
		}
	})
}

// call runs synchronously so short commands need no task or completion allocation.
func (t *Table) call(ctx context.Context, action func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case t.store.ctx.Err() != nil:
		return ErrClosed
	}
	// Resolve staged writes before sync, maintenance, or upload completion.
	t.commitGroup()
	return action()
}

// post isolates background callback panics, including those from timer goroutines.
func (t *Table) post(action func()) {
	_ = t.call(context.Background(), func() error {
		defer func() {
			if v := recover(); v != nil {
				t.lastError = fmt.Errorf("table: background panic: %v", v)
				if t.pending > 0 {
					t.schedule(upload.Delay(0))
				}
			}
		}()
		action()
		return nil
	})
}

// run serializes storage separately from commands; waiting honors cancellation.
func (t *Table) run(ctx context.Context, action func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.store.ctx.Done():
		return t.store.ctx.Err()
	case t.storageGate <- struct{}{}:
	}
	defer func() { <-t.storageGate }()
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case t.store.ctx.Err() != nil:
		return t.store.ctx.Err()
	}
	request, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.store.ctx, cancel)
	defer stop()
	defer cancel()
	return action(request)
}

func (t *Table) schedule(delay time.Duration) {
	at := time.Now().Add(delay)
	if !t.flushAt.IsZero() && !at.Before(t.flushAt) {
		return
	}
	t.flushAt = at
	t.timer.Reset(delay)
}

func (t *Table) sync(ctx context.Context) error {
	var receipts []chan struct{}
	if err := t.call(ctx, func() error {
		if err := t.flushQueued(); err != nil {
			return err
		}
		receipts = make([]chan struct{}, len(t.batches))
		for i, b := range t.batches {
			// The last receipt completes after every earlier receipt in the batch.
			last := &b.items[len(b.items)-1]
			if last.done == nil { // Replayed mutations have no waiting caller.
				last.done = make(chan struct{})
			}
			receipts[i] = last.done
		}
		return nil
	}); err != nil {
		return err
	}
	for _, done := range receipts {
		receipt := Receipt{done: done}
		if err := receipt.wait(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (t *Table) flushQueued() error {
	t.timer.Stop()
	t.flushAt = time.Time{}
	batches, err := t.prepareBatches(t.queue)
	switch err {
	case nil:
		t.queue = nil
		t.queueBytes = 0
		for i := range batches {
			b := &batches[i]
			b.index = len(t.batches)
			t.batches = append(t.batches, b)
		}
	default:
		t.lastError = fmt.Errorf("table: prepare upload: %w", err)
		t.schedule(upload.Delay(0))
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
	task := async.NewTask(func(ctx context.Context) (struct{}, error) {
		err := t.upload(ctx, b)
		t.post(func() { t.finish(b, err) })
		return struct{}{}, nil
	})
	if err := t.store.uploads.Enqueue(t.store.ctx, task); err != nil {
		t.schedule(upload.Delay(0))
		return
	}
	b.running = true
}

// Treat a storage panic like a failed attempt so the batch can retry.
func (t *Table) upload(ctx context.Context, b *batch) (err error) {
	attempt, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
	defer cancel()
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("storage panic: %v", v)
		}
	}()
	return t.store.storage.Write(attempt, b.key, b.data)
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
	t.known[path.Base(b.key)] = struct{}{}
	t.mu.Unlock()
	t.pending -= len(b.items)
	var bytes int64
	for _, item := range b.items {
		bytes += item.size
	}
	t.pendingBytes -= bytes
	t.store.releasePending(len(b.items), bytes)
	last := t.batches[len(t.batches)-1]
	t.batches[b.index] = last
	last.index = b.index
	t.batches[len(t.batches)-1] = nil
	t.batches = t.batches[:len(t.batches)-1]
	// Truncating rewrites the retained part of the segment. Batch small prefixes.
	_ = t.trimWAL(4 << 20)
	for _, item := range b.items {
		if item.done != nil {
			close(item.done)
		}
	}
	clear(b.items)
}
