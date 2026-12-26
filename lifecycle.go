package table

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/kelindar/table/internal/upload"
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
		records:     make(map[string]recordState), known: make(map[string]uint64),
	}
}

func (t *Table) load(ctx context.Context) (loaded *Table, err error) {
	candidate := t.emptyView()
	candidate.wal, err = wal.Open(t.store.options.WALDir, t.store.prefix, t.id)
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
	if err = candidate.wal.Replay(ctx, candidate.replay); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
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
	t.records, t.known, t.generation = candidate.records, candidate.known, candidate.generation
	t.versioned = candidate.versioned
	t.visible, t.cursors = candidate.visible, nil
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

// tryPoll takes storageGate only for a resident table. Never wait while
// holding mu, as a foreground refresh takes the locks in reverse order.
func (t *Table) tryPoll() (segments int, ready bool) {
	if !t.mu.TryRLock() {
		return 0, false
	}
	defer t.mu.RUnlock()
	return len(t.known), t.records != nil && t.storageGate.TryLock()
}

func (t *Table) maintain(ctx context.Context) {
	// A busy table must not delay the rest of the store's poll.
	segments, ready := t.tryPoll()
	if !ready {
		return
	}
	defer t.storageGate.Unlock()
	if ctx.Err() != nil || t.store.ctx.Err() != nil {
		return
	}

	// Only back off unused tables. Local activity, a large segment
	// backlog or the hibernation deadline always forces a poll.
	used := t.lastUsed.Load()
	idle := time.Since(t.store.started) - time.Duration(used)
	interval := t.store.options.RefreshInterval
	active := used != t.polled || idle < interval
	if !active && t.skipPolls > 0 && segments < t.compactAt && idle < interval*idleIntervals {
		t.skipPolls--
		return
	}
	t.polled, t.skipPolls = used, 0
	ctx, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
	defer cancel()
	// A storage panic must not stop polling other tables or block Close.
	defer func() {
		if v := recover(); v != nil {
			t.recordRefresh(fmt.Errorf("table: maintenance panic: %v", v))
		}
	}()
	err := t.refresh(ctx)
	t.recordRefresh(err)
	if err != nil {
		t.pollDelay = 1
		return
	}
	t.mu.RLock()
	checkpoint := len(t.known) >= t.compactAt
	t.mu.RUnlock()
	if !active && !checkpoint && t.pollDelay > 0 {
		t.pollDelay = min(2*t.pollDelay, 4)
		t.skipPolls = t.pollDelay - 1
	} else {
		t.pollDelay = 1
	}
	if checkpoint {
		if err := t.compactBacklog(ctx); err != nil {
			return
		}
	}
	if idle >= interval*idleIntervals {
		t.hibernate(ctx)
	}
}

// Stagger automatic compaction after refresh. A peer that published in the
// meantime has already done the work. CAS still arbitrates concurrent builds.
func (t *Table) compactBacklog(ctx context.Context) error {
	if !upload.Wait(ctx, upload.Delay(5)) {
		return ctx.Err()
	}
	head, _, err := t.readCheckpointPointer(ctx)
	if err != nil || head.ID != t.checkpoint {
		return err
	}
	return t.compact(ctx)
}

// commandMu guards residency and pending writes. Take mu as well on
// the final check to prevent new readers between the check and eviction.
func (t *Table) idleLocked() bool {
	return t.records != nil && t.pending == 0 &&
		time.Since(t.store.started)-time.Duration(t.lastUsed.Load()) >= t.store.options.RefreshInterval*idleIntervals
}

func (t *Table) hibernate(ctx context.Context) {
	if !t.commandMu.TryLock() {
		return
	}
	idle := t.idleLocked()
	t.commandMu.Unlock()
	if !idle || t.compact(ctx) != nil {
		return
	}
	if !t.commandMu.TryLock() {
		return
	}
	defer t.commandMu.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()

	// Reads or writes during compaction keep the cache resident.
	if !t.idleLocked() {
		return
	}
	// Close consumes the handle even on error. Reload it on the next access.
	if err := t.wal.Close(); err != nil {
		t.lastError = err
	}
	t.wal = nil
	t.records, t.known = nil, nil
	t.visible, t.cursors = 0, nil
	t.checkpoint, t.clock, t.shards = "", stamp{}, nil
	t.compactAt = checkpointSegmentLimit
	t.covered = snapshot{}
}

func (t *Table) compact(ctx context.Context) error {
	t.mu.RLock()
	hasSegments := t.records != nil && len(t.known) > 0
	t.mu.RUnlock()
	if !hasSegments && !t.versioned {
		return nil
	}
	plan, err := t.checkpointObjects(ctx)
	if err != nil {
		return err
	}
	names := plan.prunable()
	if len(names) > 0 {
		if err := t.pruneObjects(ctx, names); err != nil {
			return err
		}
	}
	// Pinned segments stay visible in listings. Wait for a fresh backlog
	// instead of rebuilding the same checkpoint on every poll.
	t.compactAt = checkpointSegmentLimit + len(plan.names) - len(names)
	return nil
}
