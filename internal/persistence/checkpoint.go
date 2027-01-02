package persistence

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/version"
)

// Attempt backs off before retrying a stale read or rejected conditional write.
func Attempt(ctx context.Context, attempt int) error {
	switch {
	case attempt >= 40:
		return checkpoint.ErrConflict
	case attempt == 0 || upload.Wait(ctx, upload.Delay(attempt-1)):
		return nil
	default:
		return ctx.Err()
	}
}

// Coverage includes segments held by older pins. Keeping it in every
// historical manifest would repeat those names once per generation.
// Only the current root needs the list for replay and pruning.
func (t Table[V]) writeCurrent(ctx context.Context, root *version.Root[V], next checkpoint.Manifest, names []string) error {
	root.Coverage = checkpoint.Pointer{}
	if len(next.Meta.Coverage) == 0 && len(names) > 0 {
		p, err := t.Parts().Write(ctx, version.CoverageTag, names)
		if err != nil {
			return err
		}
		root.Coverage = p
	}
	head, err := t.Checkpoints().WriteManifest(ctx, next)
	root.Head = head
	return err
}

func (t Table[V]) buildCheckpoint(ctx context.Context, root version.Root[V], objects int, plan *version.Retention[V]) (*checkpoint.Manifest, error) {
	head := root.Head
	previous, err := t.ReadCurrent(ctx, root, row.KeepFrames)
	if err != nil {
		return nil, err
	}
	storage := t.Checkpoints()
	if err := plan.Retain(ctx, storage, root, previous); err != nil {
		return nil, err
	}
	plan.Names, err = t.SegmentNames(ctx)
	if err != nil {
		return nil, err
	}
	if !needsCheckpoint(root, previous, objects, plan) {
		return nil, nil
	}
	next := checkpoint.Manifest{ParentID: head.ID, Meta: codec.Checkpoint{SchemaHash: t.Reader.Hash, MaxClock: previous.Meta.MaxClock}}
	// Keep small lists inline to avoid another round trip on small tables.
	if root.Index.ID == "" || len(plan.Names) < SegmentLimit {
		next.Meta.Coverage = plan.Names
	}
	if t.Paged {
		return storage.BuildPaged(ctx, previous, next, plan.Names, t.Reader)
	}
	return storage.Build(ctx, previous, next, plan.Names, t.Reader)
}

// An empty namespace needs no fence. Once pruning drains a pinned backlog,
// rebuild even an unchanged head to retire its coverage.
func needsCheckpoint[V ~uint64](root version.Root[V], previous checkpoint.Manifest, objects int, plan *version.Retention[V]) bool {
	head := root.Head
	if len(plan.Names) == 0 {
		switch {
		case head.ID == "" && objects == 0:
			return false
		case root.Last != 0 && len(previous.Meta.Coverage) >= SegmentLimit:
			return true
		}
	}
	objects -= int(root.Coverage.Parts) + plan.Extra(head, previous.Shards)
	return !head.Unchanged(previous, plan.Names, objects)
}

// SegmentNames lists distinct segment objects in replay order.
func (t Table[V]) SegmentNames(ctx context.Context) ([]string, error) { return t.Reader.Names(ctx) }

// RetryCheckpoint retries a missing object only if the root changed.
func (t Table[V]) RetryCheckpoint(ctx context.Context, etag string, err error) (bool, error) {
	if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	_, current, checkErr := t.ReadRoot(ctx)
	switch {
	case checkErr != nil:
		return false, checkErr
	case current != etag:
		return true, nil
	default:
		return false, err
	}
}

// Prune deletes segments covered by the published checkpoint. Partial
// deletion is safe to retry.
func (t Table[V]) Prune(ctx context.Context, names []string) error {
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := t.Reader.Objects.Delete(ctx, t.Key(path.Join("segments", name))); err != nil {
			return fmt.Errorf("table: delete covered segment %q: %w", name, err)
		}
	}
	return nil
}

// ReadCurrent loads the checkpoint and any separate coverage list.
func (t Table[V]) ReadCurrent(ctx context.Context, root version.Root[V], mode row.Mode) (checkpoint.Manifest, error) {
	m, err := t.Checkpoints().ReadManifest(ctx, root.Head, mode)
	if err == nil && root.Coverage.ID != "" {
		m.Meta.Coverage, err = t.Coverage(ctx, root)
	}
	return m, err
}

// Coverage reads the covered segment names without decoding inline rows.
func (t Table[V]) Coverage(ctx context.Context, root version.Root[V]) ([]string, error) {
	if root.Coverage.ID != "" {
		data, err := t.Parts().Read(ctx, root.Coverage)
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
		m, err := t.Checkpoints().ReadManifest(ctx, head, row.KeepFrames)
		return m.Meta.Coverage, err
	}
	data, err := t.Reader.Objects.Read(ctx, t.Key("checkpoints/"+head.ID+".bin"))
	if err != nil {
		return nil, err
	}
	return checkpoint.InlineCoverage(data)
}
