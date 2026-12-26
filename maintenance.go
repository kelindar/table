package table

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/upload"
)

// maintenance is serialized by storageGate. A zero threshold requests a
// sweep even if there are no new segments or the table is asleep.
type maintenance struct {
	polled               int64 // lastUsed observed at the last maintenance poll
	pollDelay, skipPolls int
	versioned            bool
	index                checkpoint.Pointer
	compactAt            int
	sweepAt              time.Time
	budget               time.Duration
}

func (m *maintenance) resetSchedule() {
	m.compactAt = checkpointSegmentLimit
	m.sweepAt = time.Now().Add(time.Hour)
}

func (m *maintenance) observeIndex(versioned bool, index checkpoint.Pointer) {
	if m.index.ID != "" && m.index != index {
		m.compactAt = 0
	}
	m.versioned, m.index = versioned, index
}

func (m *maintenance) forgetSegments(n int) {
	if m.compactAt > checkpointSegmentLimit {
		m.compactAt = max(checkpointSegmentLimit, m.compactAt-n)
	}
}

// tryPoll takes storageGate for a resident table or pending cleanup. Never wait while
// holding mu, as a foreground refresh takes the locks in reverse order.
func (t *Table) tryPoll() (segments int, ready bool) {
	if !t.mu.TryRLock() {
		return 0, false
	}
	defer t.mu.RUnlock()
	if !t.storageGate.TryLock() {
		return 0, false
	}
	if t.records == nil && t.compactAt != 0 {
		t.storageGate.Unlock()
		return 0, false
	}
	return len(t.known), true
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

	defer func() {
		if v := recover(); v != nil {
			t.recordRefresh(fmt.Errorf("table: maintenance panic: %v", v))
		}
	}()
	// A hibernated handle can release a version without loading its rows.
	if !t.isActive() {
		t.backgroundCompact(ctx, t.compact)
		return
	}
	active, evict, due := t.pollDue(segments)
	if !due {
		return
	}
	refresh, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
	defer cancel()
	err := t.refresh(refresh)
	t.recordRefresh(err)
	if err != nil {
		t.pollDelay = 1
		return
	}
	t.mu.RLock()
	checkpoint := t.afterPoll(active, len(t.known))
	t.mu.RUnlock()
	if checkpoint && !t.backgroundCompact(ctx, t.compactBacklog) {
		return
	}
	if evict {
		t.hibernate(ctx)
	}
}

func (t *Table) pollDue(segments int) (activeTable, evict, due bool) {
	if time.Now().After(t.sweepAt) {
		t.compactAt = 0
	}
	// Only back off unused tables. Local activity, a large segment
	// backlog or the hibernation deadline always forces a poll.
	used := t.lastUsed.Load()
	idle := time.Since(t.store.started) - time.Duration(used)
	interval := t.store.options.RefreshInterval
	active := used != t.polled || idle < interval
	if !active && t.skipPolls > 0 && segments < t.compactAt && idle < interval*idleIntervals {
		t.skipPolls--
		return false, false, false
	}
	t.polled, t.skipPolls = used, 0
	return active, idle >= interval*idleIntervals, true
}

// Back off only when the latest refresh found no work on an idle table.
func (m *maintenance) afterPoll(active bool, segments int) bool {
	checkpoint := segments >= m.compactAt
	if !active && !checkpoint && m.pollDelay > 0 {
		m.pollDelay = min(2*m.pollDelay, 4)
		m.skipPolls = m.pollDelay - 1
	} else {
		m.pollDelay = 1
	}
	return checkpoint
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
	if !idle || !t.backgroundCompact(ctx, t.compact) {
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
	t.resetSchedule()
	t.covered, t.prefix = snapshot{}, snapshot{}
}

// A checkpoint can take many round trips. Give it its own deadline and
// grow the budget on timeouts. Store shutdown still cancels it immediately.
func (t *Table) backgroundCompact(ctx context.Context, run func(context.Context) error) (ok bool) {
	var err error
	if t.budget == 0 {
		t.budget = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, t.budget)
	defer cancel()
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("table: compaction panic: %v", v)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.budget = min(2*t.budget, 24*time.Hour)
		}
		if err != nil {
			t.compactAt = 0
			t.recordCompaction(err)
		}
	}()
	err = run(ctx)
	return err == nil
}

func (t *Table) recordCompaction(err error) {
	t.mu.Lock()
	t.compactionErr = err
	t.mu.Unlock()
}

func (t *Table) compact(ctx context.Context) error {
	t.mu.RLock()
	sleeping, hasSegments := t.records == nil, len(t.known) > 0
	t.mu.RUnlock()
	if sleeping && t.compactAt != 0 {
		return nil
	}
	if !hasSegments && !t.versioned {
		// An interrupted first pin may leave objects without a root.
		// Only a fresh publication can fence concurrent proposals.
		entries, err := t.list(ctx, "checkpoints")
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			t.resetSchedule()
			t.recordCompaction(nil)
			return nil
		}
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
	t.recordCompaction(nil)
	// Pinned segments stay visible in listings. Wait for a fresh backlog
	// instead of rebuilding the same checkpoint on every poll.
	t.resetSchedule()
	t.compactAt += len(plan.names) - len(names)
	if len(names) >= checkpointSegmentLimit && len(names) == len(plan.names) {
		t.compactAt = 0 // Retire the now-empty coverage list on the next poll.
	}
	return nil
}
