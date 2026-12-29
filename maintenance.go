package table

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/upload"
)

// Serialized by storageGate. History releases and periodic sweeps are
// independent of the backlog of newly uploaded segments.
type maintenance struct {
	pollDelay, skipPolls         int
	held                         int // Listed segments already covered by the checkpoint.
	versioned                    bool
	released                     Version
	sweepAt                      time.Time
	refreshBudget, compactBudget time.Duration
}

func (t *Table) observeHistory(versioned bool, released Version) {
	if released != 0 && released != t.released {
		t.requestSweep()
	}
	t.versioned, t.released = versioned, released
}

func (t *Table) requestSweep() {
	t.sweepAt = time.Time{}
	t.sleepUntil.Store(0)
}

// The dispatcher only needs a hint. The worker checks the deadline again
// under storageGate, which also serializes waking and releasing a pin.
func (t *Table) deferSleepingPoll() {
	t.sleepUntil.Store(int64(t.sweepDeadline(true).Sub(t.store.started)))
}

// Keep the hourly deadline across sleep/wake cycles. Sleeping tables sweep
// daily, but a zero deadline always requests immediate cleanup.
func (m *maintenance) sweepDeadline(sleeping bool) time.Time {
	deadline := m.sweepAt
	if sleeping && !deadline.IsZero() {
		deadline = deadline.Add(23 * time.Hour)
	}
	return deadline
}

func (m *maintenance) sweepDue(sleeping bool) bool {
	return !time.Now().Before(m.sweepDeadline(sleeping))
}

func (m *maintenance) due(segments int) bool {
	return segments-m.held >= checkpointSegmentLimit || m.sweepDue(false)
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
	if t.records == nil && !t.sweepDue(true) {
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
		if t.backgroundCompact(ctx, t.compact) {
			t.deferSleepingPoll()
		}
		return
	}
	// Local access keeps rows resident but says nothing about remote changes.
	idle := time.Since(t.store.started) - time.Duration(t.lastUsed.Load())
	evict := idle >= t.store.options.RefreshInterval*idleIntervals
	if !evict && t.skipPolls > 0 && !t.due(segments) {
		t.skipPolls--
		return
	}
	t.skipPolls = 0
	if !t.backgroundRefresh(ctx) {
		return
	}
	// Refresh clears pollDelay on a new checkpoint or unseen segment.
	if !t.store.options.fixedRefresh {
		const maxTicks = int(5 * time.Minute / defaultRefreshInterval)
		t.pollDelay = min(max(1, 2*t.pollDelay), maxTicks)
		t.skipPolls = t.pollDelay - 1
	}
	t.mu.RLock()
	checkpoint := t.due(len(t.known))
	t.mu.RUnlock()
	switch {
	case evict:
		t.hibernate(ctx)
	case checkpoint:
		t.backgroundCompact(ctx, t.compactBacklog)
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
	t.replaceRows(nil, row.Index{})
	t.deferSleepingPoll()
	t.known = nil
	t.checkpoint, t.clock, t.shards = "", stamp{}, nil
	t.held = 0
	t.covered = snapshot{}
	if len(t.prefix.Segments) > idlePrefixLimit {
		t.prefix = snapshot{}
	}
}

// Bound each background operation separately. Sharded reads can need
// many round trips. Retain the learned budget across successful polls.
func backgroundAttempt(ctx context.Context, budget *time.Duration, initial time.Duration, run func(context.Context) error) error {
	*budget = max(initial, *budget)
	attempt, cancel := context.WithTimeout(ctx, *budget)
	defer cancel()
	err := run(attempt)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		*budget = min(*budget*2, 24*time.Hour)
	}
	return err
}

// Reserve one worker in each pool for short attempts.
func tryLong(busy *atomic.Int32, workers int32) bool {
	if busy.Add(1) < workers {
		return true
	}
	busy.Add(-1)
	return false
}

func (t *Table) backgroundRefresh(ctx context.Context) bool {
	if t.refreshBudget > storageAttemptTimeout {
		if !tryLong(&t.store.longRunning, maintenanceWorkers) {
			return false
		}
		defer t.store.longRunning.Add(-1)
	}
	err := backgroundAttempt(ctx, &t.refreshBudget, storageAttemptTimeout, t.refresh)
	t.recordRefresh(err)
	if err != nil {
		t.pollDelay = 1
	}
	return err == nil
}

func (t *Table) backgroundCompact(ctx context.Context, run func(context.Context) error) (ok bool) {
	if !tryLong(&t.store.longRunning, maintenanceWorkers) {
		return false
	}
	defer t.store.longRunning.Add(-1)
	var err error
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("table: compaction panic: %v", v)
		}
		if err != nil {
			t.requestSweep()
			t.recordCompaction(err)
		}
	}()
	err = backgroundAttempt(ctx, &t.compactBudget, 30*time.Second, run)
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
	if (sleeping || !hasSegments && !t.versioned) && !t.sweepDue(sleeping) {
		return nil
	}
	plan, err := t.checkpointObjects(ctx)
	if err != nil {
		return err
	}
	names := plan.Prunable()
	if len(names) > 0 {
		if err := t.pruneObjects(ctx, names); err != nil {
			return err
		}
	}
	if plan.Released != 0 {
		if err := t.finishSweep(ctx, plan.Released); err != nil {
			return err
		}
	}
	t.recordCompaction(nil)
	// Pinned segments stay visible in listings. Wait for a fresh backlog
	// instead of rebuilding the same checkpoint on every poll.
	t.sweepAt = time.Now().Add(time.Hour)
	t.held = len(plan.Names) - len(names)
	if t.versioned && len(names) >= checkpointSegmentLimit && t.held == 0 {
		t.requestSweep() // Retire the now-empty coverage list on the next poll.
	}
	return nil
}

// Acknowledge only releases included in the mark set, after all deletions.
// A racing publication leaves cleanup pending for another poll.
func (t *Table) finishSweep(ctx context.Context, released Version) error {
	root, etag, err := t.readRoot(ctx)
	if err != nil || root.PendingRelease() != released {
		return err
	}
	// Observe the pending release again if a concurrent pin wins the CAS.
	t.released = 0
	root.Swept = released
	_, err = t.publishRoot(ctx, etag, root)
	return err
}
