package table

import (
	"context"
	"slices"

	"github.com/kelindar/table/internal/persistence"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wait"
)

// Version identifies an immutable snapshot within one table. Zero is invalid.
type Version uint64

type tableRoot = version.Root[Version]

func (t *Table) disk() persistence.Table[Version] {
	s := t.store
	return persistence.Table[Version]{
		Reader: segments.Reader{Objects: s.storage, Prefix: s.prefix, Table: t.id, Fields: t.fields, Hash: t.hash, MaxValueBytes: s.options.MaxValueBytes},
		Paged:  t.pages != nil, Limit: s.options.MaxObjectBytes, MaxRowBytes: t.maxRowBytes, Validation: &t.versions, Mu: &s.mu,
	}
}

// Pin flushes this table's pending writes and retains the durable snapshot
// until Unpin. Concurrent uploads may be included. IDs start at one.
func (t *Table) Pin(ctx context.Context) (Version, error) {
	switch {
	case t.historical:
		return 0, ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return 0, ErrClosed
	}
	if err := flushTables(ctx, []*Table{t}); err != nil {
		return 0, err
	}
	var v Version
	err := t.run(ctx, func(ctx context.Context) error {
		var err error
		v, err = t.changeVersion(ctx, 0)
		return err
	})
	return v, err
}

// Unpin releases v for garbage collection. Already opened views stay usable.
func (t *Table) Unpin(ctx context.Context, v Version) error {
	switch {
	case t.historical:
		return ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return ErrClosed
	case v == 0:
		return ErrNotFound
	}
	return t.run(ctx, func(ctx context.Context) error {
		_, err := t.changeVersion(ctx, v)
		return err
	})
}

// Each attempt lists segments after reading the root. If a checkpoint
// advances and prunes any of them, our conditional write must fail.
func (t *Table) changeVersion(ctx context.Context, remove Version) (Version, error) {
	for attempt := 0; ; attempt++ {
		if err := persistence.Attempt(ctx, attempt); err != nil {
			return 0, err
		}
		if t.store.state.Load() != storeOpen {
			return 0, ErrClosed
		}
		disk := t.disk()
		root, etag, err := disk.ReadRoot(ctx)
		if err != nil {
			return 0, err
		}
		t.observeHistory(root.Last != 0, root.PendingRelease())
		change := version.Change{Parts: disk.Parts(), Prefix: &t.prefix}
		err = root.Update(ctx, &change, remove, t.uncovered, t.isActive)
		retry, err := disk.RetryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return 0, err
		}
		ok, err := disk.PublishRoot(ctx, etag, root)
		switch {
		case err != nil:
			t.requestSweep() // Publication may have left an unreachable proposal.
			return 0, err
		case ok:
			if remove != 0 {
				t.lastReleased.Store(uint64(remove))
				t.store.versions.Release(t.id, remove, root.Released)
			}
			t.observeHistory(true, root.PendingRelease())
			change.Commit(ctx)
			return root.Last, nil
		}
		change.Discard(ctx)
	}
}

// Only the coverage prefix of an inline checkpoint is needed. Never
// decode its rows or read a shard to pin a version.
func (t *Table) uncovered(ctx context.Context, root tableRoot) ([]string, error) {
	disk := t.disk()
	names, err := disk.SegmentNames(ctx)
	if err != nil || root.Head.ID == "" || len(names) == 0 {
		return names, err
	}
	// Only reuse standalone coverage. An inline checkpoint or manifest
	// is part of the snapshot, so its read must still detect damage.
	covered := t.covered.Segments
	if root.Coverage.ID == "" || t.covered.Head != root.Coverage {
		covered, err = disk.Coverage(ctx, root)
		if err != nil {
			return nil, err
		}
		if root.Coverage.ID != "" && t.isActive() {
			t.covered = version.Snapshot{Head: root.Coverage, Segments: covered}
		}
	}
	return version.ExcludeNames(names, covered), nil
}

// Version loads v as a read-only table. A missing or released version
// returns ErrNotFound. No WAL, polling or upload workers attach to the view.
func (t *Table) Version(ctx context.Context, v Version) (*Table, error) {
	// Historical handles share the live table's validation queue.
	if t.historical {
		s := t.store
		s.mu.Lock()
		if live := s.tables[t.id]; live != nil {
			t = live
		}
		s.mu.Unlock()
	}
	for {
		if t.store.state.Load() != storeOpen {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if uint64(v) == t.lastReleased.Load() || v == 0 {
			return nil, ErrNotFound
		}
		root, etag, err := t.versions.Read(ctx, &t.store.mu, t.store.storage, t.key("checkpoint.bin"))
		if err != nil {
			return nil, err
		}
		if v > root.Last {
			return nil, ErrNotFound
		}
		view, err := t.loadVersion(ctx, root, v)
		retry, err := t.disk().RetryCheckpoint(ctx, etag, err)
		if !retry {
			return view, err
		}
	}
}

// Recheck the cache after a concurrent load using the root we validated
// during this call. A failed load leaves the slot available for retry.
func (t *Table) loadVersion(ctx context.Context, root tableRoot, v Version) (*Table, error) {
	for {
		view, done, load := t.store.versions.Slot(t.id, v, root.Released)
		switch {
		case load:
			view, err := t.openVersion(ctx, root, v, view)
			t.store.versions.Finish(done, view)
			return view, err
		case view != nil:
			return view, nil
		}
		if err := wait.For(ctx, done); err != nil {
			return nil, err
		}
		if t.store.state.Load() != storeOpen {
			return nil, ErrClosed
		}
	}
}

func (t *Table) openVersion(ctx context.Context, root tableRoot, v Version, cached *Table) (*Table, error) {
	parts := t.disk().Parts()
	c, err := root.ReadCatalog(ctx, parts)
	if err != nil {
		return nil, err
	}
	pins, err := c.ReadPage(ctx, parts, c.Locate(uint64(v)))
	if err != nil {
		return nil, err
	}
	if root.Released != 0 {
		t.store.versions.Confirm(t.id, pins, root.Released)
	}
	i, j := pins.Find(uint64(v))
	if i < 0 {
		// Only a validated catalog can prove permanent absence.
		if v <= root.Last {
			t.lastReleased.Store(uint64(v))
		}
		return nil, ErrNotFound
	}
	// An unrelated Unpin invalidates membership, not immutable data.
	// Once membership is confirmed, keep the decoded rows and indexes.
	if cached != nil {
		return cached, nil
	}
	p := pins[i]
	names, err := version.ReadPrefix(ctx, parts, p.Prefix, nil)
	if err != nil {
		return nil, err
	}
	names = append(names, p.Segments[:p.Pins[j].End]...)
	slices.Sort(names)
	view := t.emptyView()
	view.historical = true
	if t.pages != nil {
		view.pages = new(pages)
		if err := view.setPages(ctx, tableRoot{Head: p.Head}, names); err != nil {
			return nil, err
		}
		return view, nil
	}
	if err := view.refreshCheckpoint(ctx, tableRoot{Head: p.Head}); err != nil {
		return nil, err
	}
	reader := view.disk().Reader
	for _, name := range names {
		seg, err := reader.Read(ctx, name)
		if err != nil {
			return nil, err
		}
		if err := view.mergeSegment(name, seg); err != nil {
			return nil, err
		}
	}
	view.columns.Compact(view.fields)
	return view, nil
}
