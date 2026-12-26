package table

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"golang.org/x/sync/errgroup"
)

type segmentState struct {
	generation uint64
	covered    bool
}

// Refresh pulls changes from S3 into this table without waiting for uploads.
// Active tables normally poll every five seconds. Call Refresh to read
// another writer's changes sooner after its upload succeeds.
// If a read fails or the context expires, already merged changes remain
// visible. Retrying resumes the merge. [Table.Stats] reports the outcome.
func (t *Table) Refresh(ctx context.Context) error {
	if t.historical {
		return ErrReadOnly
	}
	return t.runActive(ctx, func(ctx context.Context) error {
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
	entries, err := t.list(ctx, "segments")
	if err != nil {
		return false, err
	}
	root, etag, err := t.readRoot(ctx)
	if err != nil {
		return false, err
	}
	t.observeHistory(root.Last != 0, root.PendingRelease())
	if root.Coverage != t.covered.Head {
		t.covered = snapshot{}
	}
	head := root.Head
	changed := head.ID != "" && head.ID != t.checkpoint
	if changed {
		t.prefix = snapshot{}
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

const maxShardReads = 4

func (t *Table) mergeShards(ctx context.Context, m checkpoint.Manifest) error {
	changed := checkpoint.Changed(t.shards, m.Shards)
	switch len(changed) {
	case 0:
		return nil
	case 1:
		return t.mergeShard(ctx, m, changed[0])
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(maxShardReads)
	for _, i := range changed {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error { return t.mergeShard(ctx, m, i) })
	}
	return group.Wait()
}

func (t *Table) mergeShard(ctx context.Context, m checkpoint.Manifest, i int) (err error) {
	defer recoverStorage(&err)
	if err := ctx.Err(); err != nil {
		return err
	}
	records, err := t.readShard(ctx, m, i, cacheRows)
	if err != nil {
		return err
	}
	return t.call(ctx, func() error {
		return t.mergeCheckpoint(diskCheckpoint{Records: records, MaxClock: m.Meta.MaxClock})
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
