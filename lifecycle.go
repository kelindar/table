package table

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

func (t *Table) isActive() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.records != nil
}

func (t *Table) touch() {
	t.lastUsed.Store(int64(time.Since(t.store.started)))
}

// lockRows leaves mu locked on success. A sleeping table must
// reload outside mu, then recheck residency in case maintenance won the race.
func (t *Table) lockRows(ctx context.Context, lock sync.Locker) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lock.Lock()
		if t.records != nil {
			t.touch()
			return nil
		}
		lock.Unlock()
		if err := t.runActive(ctx, nil); err != nil {
			return err
		}
	}
}

// runActive holds the storage gate through wake-up and the optional action.
// A reader or writer passes nil and reacquires its own lock after wake-up.
func (t *Table) runActive(ctx context.Context, action func(context.Context) error) error {
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case t.store.state.Load() != storeOpen:
		return ErrClosed
	}
	return t.run(ctx, func(ctx context.Context) error {
		if t.store.state.Load() != storeOpen {
			return ErrClosed
		}
		if err := t.activate(ctx); err != nil {
			return err
		}
		t.touch()
		if action == nil {
			return nil
		}
		return action(ctx)
	})
}

func (t *Table) emptyView() *Table {
	return &Table{commandMu: wait.NewGate(),
		store: t.store, id: t.id, hash: t.hash, schema: t.schema, fields: t.fields,
		maxRowBytes: t.maxRowBytes,
		records:     make(map[string]recordState), known: make(map[string]segmentState),
	}
}

func (t *Table) load(ctx context.Context) (loaded *Table, err error) {
	candidate := t.emptyView()
	candidate.wal, err = wal.OpenFor(t.store.options.WALDir, t.store.destination, t.store.prefix, t.id)
	if err != nil {
		return nil, err
	}
	defer func() {
		// A storage panic also leaves the candidate unpublished.
		if loaded == nil {
			err = candidate.discard(err)
		}
	}()
	// Load durable stamps first so replay only queues changes missing from storage.
	if err = candidate.refresh(ctx); err != nil {
		return nil, err
	}
	if err = candidate.replayWAL(ctx); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	candidate.columns.Compact(candidate.fields)
	_ = candidate.trimWAL(0)
	candidate.recordRefresh(nil)
	candidate.pollDelay = 1
	candidate.touch()
	return candidate, nil
}

// Unpublished tables have no workers to drain and own all replay reservations.
func (t *Table) discard(cause error) error {
	t.store.releasePending(t.pending, t.pendingBytes)
	if err := t.wal.Close(); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func (t *Table) activate(ctx context.Context) error {
	if t.isActive() {
		return nil
	}
	candidate, err := t.load(ctx)
	if err != nil {
		t.recordRefresh(err)
		return err
	}
	if err := t.call(ctx, func() error {
		if t.store.state.Load() != storeOpen {
			return ErrClosed
		}
		t.install(candidate)
		if t.pending > 0 {
			t.schedule(0)
		}
		return nil
	}); err != nil {
		return candidate.discard(err)
	}
	return nil
}

// install transfers ownership of an unpublished candidate to the table.
func (t *Table) install(candidate *Table) {
	t.mu.Lock()
	t.replaceRows(candidate.records, candidate.columns)
	t.sleepUntil.Store(0)
	t.known, t.generation = candidate.known, candidate.generation
	t.held = candidate.held
	t.observeHistory(candidate.versioned, candidate.released)
	t.clock, t.checkpoint, t.shards = candidate.clock, candidate.checkpoint, candidate.shards
	t.pollDelay, t.skipPolls = 1, 0
	t.lastRefresh, t.refreshErr = candidate.lastRefresh, candidate.refreshErr
	t.mu.Unlock()
	if candidate.lastError != nil {
		t.lastError = candidate.lastError
	}
	t.wal = candidate.wal
	t.queue, t.queueBytes = candidate.queue, candidate.queueBytes
	t.pending, t.pendingBytes = candidate.pending, candidate.pendingBytes
}
