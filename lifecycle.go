package table

import (
	"context"
	"time"

	"github.com/kelindar/table/internal/upload"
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

func (t *Table) ensureActive(ctx context.Context) error {
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case t.isActive():
		return nil
	}
	return t.runActive(ctx, func(context.Context) error { return nil })
}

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
		return action(ctx)
	})
}

func (t *Table) load(ctx context.Context) (_ *Table, err error) {
	candidate := &Table{
		store: t.store, id: t.id, hash: t.hash, schema: t.schema, fields: t.fields,
		maxRowBytes: t.maxRowBytes,
		records:     make(map[string]recordState), known: make(map[string]struct{}),
	}
	candidate.wal, err = wal.Open(t.store.options.WALDir, t.store.prefix, t.id)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			t.store.releasePending(candidate.pending, candidate.pendingBytes)
			_ = candidate.wal.Close()
		}
	}()
	// Load durable stamps first so replay only queues changes missing from storage.
	if err = candidate.refresh(ctx); err != nil {
		return nil, err
	}
	if err = candidate.wal.Replay(ctx, candidate.replay); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	_ = candidate.trimWAL(0)
	candidate.recordRefresh(nil)
	return candidate, nil
}

func (t *Table) activate(ctx context.Context) error {
	switch {
	case t.isActive():
		return nil
	case t.store.state.Load() != storeOpen:
		return ErrClosed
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
		t.store.releasePending(candidate.pending, candidate.pendingBytes)
		_ = candidate.wal.Close()
		return err
	}
	return nil
}

// install transfers ownership of an unpublished candidate to the table.
func (t *Table) install(candidate *Table) {
	t.mu.Lock()
	t.records, t.known = candidate.records, candidate.known
	t.visible, t.cursors = candidate.visible, nil
	t.clock, t.checkpoint, t.shards = candidate.clock, candidate.checkpoint, candidate.shards
	t.pollDelay, t.skipPolls = 1, 0
	t.lastRefresh, t.refreshErr = candidate.lastRefresh, candidate.refreshErr
	t.touch()
	t.mu.Unlock()
	if candidate.lastError != nil {
		t.lastError = candidate.lastError
	}
	t.wal = candidate.wal
	t.queue, t.queueBytes = candidate.queue, candidate.queueBytes
	t.pending, t.pendingBytes = candidate.pending, candidate.pendingBytes
}

func (t *Table) maintain(ctx context.Context) {
	if !t.isActive() {
		return
	}
	_ = t.run(ctx, func(ctx context.Context) error {
		if !t.isActive() {
			return nil
		}

		// Only back off unused tables. Local activity, a large segment
		// backlog or the hibernation deadline always forces a poll.
		used := t.lastUsed.Load()
		idle := time.Since(t.store.started) - time.Duration(used)
		interval := t.store.options.RefreshInterval
		t.mu.RLock()
		segments := len(t.known)
		t.mu.RUnlock()
		active := used != t.polled || idle < interval
		if !active && t.skipPolls > 0 && segments < checkpointSegmentLimit && idle < interval*idleIntervals {
			t.skipPolls--
			return nil
		}
		t.polled = used
		t.skipPolls = 0
		if active {
			t.pollDelay = 1
		}
		err := t.refresh(ctx)
		t.recordRefresh(err)
		if err != nil {
			t.pollDelay = 1
			return err
		}
		t.mu.RLock()
		checkpoint := len(t.known) >= checkpointSegmentLimit
		t.mu.RUnlock()
		if !active && !checkpoint && t.pollDelay > 0 {
			t.pollDelay = min(2*t.pollDelay, 4)
			t.skipPolls = t.pollDelay - 1
		} else {
			t.pollDelay = 1
		}
		if checkpoint {
			if err := t.compactBacklog(ctx); err != nil {
				return err
			}
		}
		return t.hibernate(ctx)
	})
}

// Stagger automatic compaction after refresh. A peer that published in the
// meantime has already done the work. CAS still arbitrates concurrent builds.
func (t *Table) compactBacklog(ctx context.Context) error {
	if !upload.Wait(ctx, upload.Delay(5)) {
		return ctx.Err()
	}
	head, _, _, err := t.readCheckpointPointer(ctx)
	if err != nil || head.ID != t.checkpoint {
		return err
	}
	return t.compact(ctx)
}

func (t *Table) idle() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.records != nil && t.pending == 0 &&
		time.Since(t.store.started)-time.Duration(t.lastUsed.Load()) >= t.store.options.RefreshInterval*idleIntervals
}

func (t *Table) hibernate(ctx context.Context) error {
	var idle bool
	if err := t.call(ctx, func() error { idle = t.idle(); return nil }); err != nil || !idle {
		return err
	}
	if err := t.compact(ctx); err != nil {
		return err
	}
	return t.call(ctx, func() error {
		t.mu.Lock()
		defer t.mu.Unlock()

		// Reads or writes during compaction keep the cache resident.
		if t.records == nil || t.pending != 0 ||
			time.Since(t.store.started)-time.Duration(t.lastUsed.Load()) < t.store.options.RefreshInterval*idleIntervals {
			return nil
		}
		if err := t.wal.Close(); err != nil {
			return err
		}
		t.wal = nil
		t.records, t.known = nil, nil
		t.visible, t.cursors = 0, nil
		t.checkpoint, t.clock, t.shards = "", stamp{}, nil
		return nil
	})
}

func (t *Table) finalize(ctx context.Context) error {
	return t.run(ctx, func(ctx context.Context) error {
		if !t.isActive() {
			return nil
		}
		return t.compact(ctx)
	})
}

func (t *Table) compact(ctx context.Context) error {
	t.mu.RLock()
	hasSegments := len(t.known) > 0
	t.mu.RUnlock()
	if !hasSegments {
		return nil
	}
	if err := t.checkpointObjects(ctx); err != nil {
		return err
	}
	return t.pruneObjects(ctx)
}
