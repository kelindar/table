package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/version"
)

type compaction = version.Retention[Version]

// Build from durable objects and return the matching cleanup plan.
// A pin racing publication either wins the CAS (and we retry), or sees
// the new checkpoint and excludes its covered segments.
func (t *Table) checkpointObjects(ctx context.Context) (*compaction, error) {
	if err := t.loadSchema(ctx); err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		if err := publicationAttempt(ctx, attempt); err != nil {
			return nil, err
		}
		// The listing must precede the root read so we never collect objects
		// belonging to a newer publication.
		candidates, err := store.List(ctx, t.store.storage, t.store.prefix, t.id, "checkpoints")
		if err != nil {
			return nil, err
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return nil, err
		}
		plan := compaction{Released: root.PendingRelease()}
		next, err := t.buildCheckpoint(ctx, root, len(candidates), &plan)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return nil, err
		case next == nil:
			return &plan, nil
		}
		if err := t.writeCurrent(ctx, &root, *next, plan.Names); err != nil {
			return nil, err
		}
		advanced, err := t.advance(ctx, etag, &root, *next, &plan)
		switch {
		case err != nil:
			return nil, fmt.Errorf("table: advance checkpoint pointer: %w", err)
		case advanced:
			return &plan, t.parts().Collect(ctx, candidates, plan.Live, root.Head, next.Shards)
		}
	}
}

// Pins can advance the root much faster than a compactor can replay the
// log. If only the version index changed, the immutable checkpoint is
// still valid. Retry the CAS once without replaying or uploading again.
func (t *Table) advance(ctx context.Context, etag string, root *tableRoot, next checkpoint.Manifest, plan *compaction) (bool, error) {
	if ok, err := t.publishRoot(ctx, etag, *root); ok || err != nil {
		return ok, err
	}
	current, etag, err := t.readRoot(ctx)
	if err != nil || current.Head.ID != next.ParentID {
		return false, err
	}
	root.Last, root.Index = current.Last, current.Index
	root.Released, root.Swept = current.Released, current.Swept
	if ok, err := t.publishRoot(ctx, etag, *root); !ok || err != nil {
		return false, err
	}

	// The winning index can retain different segments, pages and shards.
	// Refresh the entire mark set before deleting anything. If an index
	// disappears during this read, restart with a fresh listing.
	err = plan.Retain(ctx, t.checkpoints(), *root, next)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return true, err
}
