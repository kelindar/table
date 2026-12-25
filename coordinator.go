package table

import (
	"context"
	"fmt"
	"path"
	"time"

	"github.com/kelindar/table/internal/upload"
)

// A gate serializes operations while allowing a caller to abandon its wait.
type gate chan struct{}

func (g gate) Lock()   { g <- struct{}{} }
func (g gate) Unlock() { <-g }

func (g gate) TryLock() bool {
	select {
	case g <- struct{}{}:
		return true
	default:
		return false
	}
}

func (g gate) acquire(ctx context.Context) error {
	if !g.TryLock() {
		select {
		case g <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		g.Unlock()
		return err
	}
	return nil
}

func (t *Table) start() {
	if t.commandMu == nil {
		t.commandMu = make(gate, 1)
	}
	t.storageGate = make(gate, 1)
	if t.store.options.WALDir != "" {
		t.handoff = make(chan struct{})
	}
	if t.pending > 0 {
		t.post(func() error { t.schedule(0); return nil })
	}
}

// call runs synchronously so short commands need no task or completion allocation.
func (t *Table) call(ctx context.Context, action func() error) error {
	if err := t.commandMu.acquire(ctx); err != nil {
		return err
	}
	defer t.commandMu.Unlock()
	if t.store.ctx.Err() != nil {
		return ErrClosed
	}
	return action()
}

// post isolates background callback panics, including those from timer goroutines.
func (t *Table) post(action func() error) {
	_ = t.call(context.Background(), func() error {
		defer func() {
			if v := recover(); v != nil {
				t.lastError = fmt.Errorf("table: background panic: %v", v)
				if t.pending > 0 {
					t.schedule(upload.Delay(0))
				}
			}
		}()
		return action()
	})
}

// run serializes storage separately from commands; waiting honors cancellation.
func (t *Table) run(ctx context.Context, action func(context.Context) error) error {
	// Close takes this gate for final compaction before canceling the store.
	if err := t.storageGate.acquire(ctx); err != nil {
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
		t.post(func() error {
			// An earlier callback may have been waiting for the command
			// lock while Flush consumed its deadline and a writer reset it.
			if !t.flushAt.IsZero() && time.Until(t.flushAt) <= 0 {
				return t.flushQueued()
			}
			return nil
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
			t.lastError = fmt.Errorf("table: prepare upload: %w", err)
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
	b.running = t.store.uploads.TryEnqueue(func() {
		err := t.upload(t.store.ctx, b)
		t.post(func() error { t.finish(b, err); return nil })
	})
	if !b.running {
		t.schedule(upload.Delay(0))
	}
}

// Treat a storage panic like a failed attempt so the batch can retry.
func (t *Table) upload(ctx context.Context, b *batch) (err error) {
	attempt, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
	defer cancel()
	defer recoverStorage(&err)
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
	t.known[path.Base(b.key)] = t.generation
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
	_ = t.trimWAL(4 << 20)
	for _, item := range b.items {
		if item.done != nil {
			close(item.done)
		}
	}
	clear(b.items)
}
