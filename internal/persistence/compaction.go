package persistence

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/version"
)

// SegmentLimit is the backlog that triggers a checkpoint.
const SegmentLimit = 64

// CheckpointObjects builds from durable objects and returns the matching cleanup plan.
// A pin racing publication either wins the CAS (and we retry), or sees
// the new checkpoint and excludes its covered segments.
func (t Table[V]) CheckpointObjects(ctx context.Context) (*version.Retention[V], error) {
	for attempt := 0; ; attempt++ {
		if err := Attempt(ctx, attempt); err != nil {
			return nil, err
		}
		// The listing must precede the root read so we never collect objects
		// belonging to a newer publication.
		candidates, err := store.List(ctx, t.Reader.Objects, t.Reader.Prefix, t.Reader.Table, "checkpoints")
		if err != nil {
			return nil, err
		}
		root, etag, err := t.ReadRoot(ctx)
		if err != nil {
			return nil, err
		}
		plan := version.Retention[V]{Released: root.PendingRelease()}
		next, err := t.buildCheckpoint(ctx, root, len(candidates), &plan)
		retry, err := t.RetryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return nil, err
		case next == nil && len(plan.Names) == 0:
			return &plan, nil
		}
		if next != nil {
			if err := t.writeCurrent(ctx, &root, *next, plan.Names); err != nil {
				return nil, err
			}
			advanced, err := t.advance(ctx, etag, &root, *next, &plan)
			if err != nil {
				return nil, fmt.Errorf("table: advance checkpoint pointer: %w", err)
			}
			if !advanced {
				continue
			}
		}
		if err := plan.RetainScans(ctx, t.Reader.Objects, t.Key("scans"), t.Checkpoints()); err != nil {
			return nil, err
		}
		if next == nil {
			return &plan, nil
		}
		return &plan, t.Parts().Collect(ctx, candidates, plan.Live, root.Head, next.Shards)
	}
}

// Pins can advance the root much faster than a compactor can replay the
// log. If only the version index changed, the immutable checkpoint is
// still valid. Retry the CAS once without replaying or uploading again.
func (t Table[V]) advance(ctx context.Context, etag string, root *version.Root[V], next checkpoint.Manifest, plan *version.Retention[V]) (bool, error) {
	if ok, err := t.PublishRoot(ctx, etag, *root); ok || err != nil {
		return ok, err
	}
	current, etag, err := t.ReadRoot(ctx)
	if err != nil || current.Head.ID != next.ParentID {
		return false, err
	}
	root.Last, root.Index = current.Last, current.Index
	root.Released, root.Swept = current.Released, current.Swept
	if ok, err := t.PublishRoot(ctx, etag, *root); !ok || err != nil {
		return false, err
	}

	// The winning index can retain different segments, pages and shards.
	// Refresh the entire mark set before deleting anything. If an index
	// disappears during this read, restart with a fresh listing.
	err = plan.Retain(ctx, t.Checkpoints(), *root, next)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return true, err
}
