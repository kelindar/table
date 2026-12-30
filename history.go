package table

import (
	"context"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
)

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
		if err := publicationAttempt(ctx, attempt); err != nil {
			return 0, err
		}
		if t.store.state.Load() != storeOpen {
			return 0, ErrClosed
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return 0, err
		}
		t.observeHistory(root.Last != 0, root.PendingRelease())
		change := version.Change{Parts: t.parts(), Prefix: &t.prefix}
		err = root.Update(ctx, &change, remove, t.uncovered, t.isActive)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return 0, err
		}
		ok, err := t.publishRoot(ctx, etag, root)
		switch {
		case err != nil:
			t.requestSweep() // Publication may have left an unreachable proposal.
			return 0, err
		case ok:
			if remove != 0 {
				t.noteRelease(remove, root.Released)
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
	names, err := t.segmentNames(ctx)
	if err != nil || root.Head.ID == "" || len(names) == 0 {
		return names, err
	}
	// Only reuse standalone coverage. An inline checkpoint or manifest
	// is part of the snapshot, so its read must still detect damage.
	covered := t.covered.Segments
	if root.Coverage.ID == "" || t.covered.Head != root.Coverage {
		covered, err = t.coverage(ctx, root)
		if err != nil {
			return nil, err
		}
		if root.Coverage.ID != "" && t.isActive() {
			t.covered = version.Snapshot{Head: root.Coverage, Segments: covered}
		}
	}
	return version.ExcludeNames(names, covered), nil
}

func (t *Table) coverage(ctx context.Context, root tableRoot) ([]string, error) {
	if root.Coverage.ID != "" {
		data, err := t.parts().Read(ctx, root.Coverage)
		if err != nil {
			return nil, err
		}
		var names []string
		if err := codec.Unpack(version.CoverageTag, data, &names); err != nil {
			return nil, err
		}
		return names, checkpoint.ValidateCoverage(names)
	}
	head := root.Head
	if head.Parts != 0 {
		m, err := t.checkpoints().ReadManifest(ctx, head, keepFrames)
		return m.Meta.Coverage, err
	}
	data, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.ID+".bin"))
	if err != nil {
		return nil, err
	}
	return checkpoint.InlineCoverage(data)
}
