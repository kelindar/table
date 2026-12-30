package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/version"
	"golang.org/x/sync/errgroup"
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

// Consume quiet ticks before queueing work. Never wait on a busy table
// or hold its locks while waiting for a worker.
func (t *Table) pollReady(now int64) bool {
	if t.sleepUntil.Load() > now || !t.storageGate.TryLock() {
		return false
	}
	defer t.storageGate.Unlock()
	if !t.mu.TryRLock() {
		return false
	}
	defer t.mu.RUnlock()
	if t.records == nil || t.skipPolls == 0 || t.idle(now) || t.due(len(t.known)) {
		return true
	}
	t.skipPolls--
	return false
}

func (t *Table) maintain(ctx context.Context) {
	if !t.storageGate.TryLock() {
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
		if t.sweepDue(true) && t.backgroundCompact(ctx, t.compact) {
			t.deferSleepingPoll()
		}
		return
	}
	evict := t.idle(int64(time.Since(t.store.started)))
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

func (t *Table) idle(now int64) bool {
	return time.Duration(now-t.lastUsed.Load()) >= t.store.options.RefreshInterval*idleIntervals
}

// commandMu guards residency and pending writes. Take mu as well on
// the final check to prevent new readers between the check and eviction.
func (t *Table) idleLocked() bool {
	return t.records != nil && t.pending == 0 && t.idle(int64(time.Since(t.store.started)))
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
	t.covered = version.Snapshot{}
	if len(t.prefix.Segments) > version.IdlePrefixLimit {
		t.prefix = version.Snapshot{}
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

type segmentState struct {
	generation uint64
	covered    bool
}

// Refresh pulls changes from S3 into this table without waiting for uploads.
// This bypasses the automatic polling delay and resets its backoff.
// If a read fails or the context expires, already merged changes remain
// visible. Retrying resumes the merge. [Table.Stats] reports the outcome.
func (t *Table) Refresh(ctx context.Context) error {
	if t.historical {
		return ErrReadOnly
	}
	return t.runActive(ctx, func(ctx context.Context) error {
		t.pollDelay, t.skipPolls = 0, 0
		err := t.refresh(ctx)
		t.recordRefresh(err)
		return err
	})
}

func (t *Table) refresh(ctx context.Context) error {
	for {
		retry, err := t.refreshOnce(ctx)
		if !retry {
			return err
		}
	}
}

func (t *Table) refreshOnce(ctx context.Context) (bool, error) {
	// A concurrent upload may be absent from the listing. Stamp it
	// with this generation so it survives the sweep below.
	t.mu.Lock()
	t.generation++
	t.mu.Unlock()

	// List before reading the pointer: a segment already pruned from this
	// listing must be represented by the snapshot we are about to read.
	entries, err := store.List(ctx, t.store.storage, t.store.prefix, t.id, "segments")
	if err != nil {
		return false, err
	}
	root, etag, err := t.readRoot(ctx)
	if err != nil {
		return false, err
	}
	t.observeHistory(root.Last != 0, root.PendingRelease())
	if root.Coverage != t.covered.Head {
		t.covered = version.Snapshot{}
	}
	head := root.Head
	changed := head.ID != "" && head.ID != t.checkpoint
	if changed {
		t.prefix = version.Snapshot{}
		t.pollDelay = 0
		retry, err := t.retryCheckpoint(ctx, etag, t.refreshCheckpoint(ctx, root))
		if retry || err != nil {
			return retry, err
		}
	}
	retry, err := t.refreshSegments(ctx, t.unseen(entries), etag, changed)
	if retry || err != nil {
		return retry, err
	}
	t.sweepSegments()
	return false, ctx.Err()
}

func (t *Table) refreshSegments(ctx context.Context, names []string, etag string, changed bool) (bool, error) {
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		t.pollDelay = 0
		seg, err := t.readSegment(ctx, name)

		// The listing may predate more than one round of pruning.
		if changed && errors.Is(err, fs.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return t.retryCheckpoint(ctx, etag, err)
		}
		if err := t.call(ctx, func() error {
			t.mu.Lock()
			defer t.unlockRows()
			return t.mergeSegment(name, seg)
		}); err != nil {
			return false, err
		}
	}

	return false, nil
}

// Only forget missing segments after a full scan succeeds.
func (t *Table) sweepSegments() {
	t.mu.Lock()
	t.held = 0
	for name, state := range t.known {
		switch {
		case state.generation != t.generation:
			delete(t.known, name)
		case state.covered && t.versioned:
			t.held++
		}
	}
	t.mu.Unlock()
}

func (t *Table) refreshCheckpoint(ctx context.Context, root tableRoot) error {
	m, err := t.readCurrent(ctx, root, cacheRows)
	if err != nil {
		return err
	}
	if len(m.Shards) > 0 && !t.coversCheckpoint(m) {
		if err := t.mergeShards(ctx, m); err != nil {
			return err
		}
	}
	if err := t.call(ctx, func() error { return t.mergeCheckpoint(m.Meta) }); err != nil {
		return err
	}
	// Serialized by the storage gate. Only cache a fully merged generation.
	t.checkpoint, t.shards = root.Head.ID, m.Shards
	return nil
}

// Coverage includes every segment added to the parent. A skipped generation
// or a forgotten segment after pruning requires the normal shard merge.
func (t *Table) coversCheckpoint(m checkpoint.Manifest) bool {
	if m.ParentID == "" || m.ParentID != t.checkpoint {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, name := range m.Meta.Coverage {
		if _, ok := t.known[name]; !ok {
			return false
		}
	}
	return true
}

func (t *Table) mergeShards(ctx context.Context, m checkpoint.Manifest) error {
	changed := checkpoint.Changed(t.shards, m.Shards)
	switch len(changed) {
	case 0:
		return nil
	case 1:
		return t.mergeShard(ctx, m, changed[0])
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(store.MaxShardReads)
	for _, i := range changed {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error { return t.mergeShard(ctx, m, i) })
	}
	return group.Wait()
}

func (t *Table) mergeShard(ctx context.Context, m checkpoint.Manifest, i int) (err error) {
	defer store.Recover(&err)
	if err := ctx.Err(); err != nil {
		return err
	}
	records, err := t.checkpoints().ReadShard(ctx, m, i, cacheRows)
	if err != nil {
		return err
	}
	return t.call(ctx, func() error {
		return t.mergeCheckpoint(codec.Checkpoint{Records: records, MaxClock: m.Meta.MaxClock})
	})
}

func (t *Table) recordRefresh(err error) {
	if errors.Is(err, context.Canceled) && t.store.state.Load() != storeOpen {
		return
	}
	t.mu.Lock()
	t.refreshErr = err
	if err == nil {
		t.lastRefresh = time.Now()
	}
	t.mu.Unlock()
}

// Mark known segments together, then release the lock before any reads.
// Unseen segments are recorded only after their mutations have been applied.
func (t *Table) unseen(entries []fs.DirEntry) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".bin") {
			continue
		}
		if state, ok := t.known[name]; ok {
			state.generation = t.generation
			t.known[name] = state
		} else {
			names = append(names, name)
		}
	}
	return names
}
