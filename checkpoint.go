package table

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

func (t *Table) checkpoints() checkpoint.Store {
	return checkpoint.Store{Parts: t.parts(), Fields: t.fields, Hash: t.hash, MaxRowBytes: t.maxRowBytes, MaxValueBytes: t.maxValueBytes()}
}

// A stale read and a rejected conditional write both mean another writer
// advanced the root. Back off before rebuilding either kind of publication.
func publicationAttempt(ctx context.Context, attempt int) error {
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
func (t *Table) writeCurrent(ctx context.Context, root *tableRoot, next checkpoint.Manifest, names []string) error {
	root.Coverage = checkpoint.Pointer{}
	if len(next.Meta.Coverage) == 0 && len(names) > 0 {
		p, err := t.parts().Write(ctx, version.CoverageTag, names)
		if err != nil {
			return err
		}
		root.Coverage = p
	}
	head, err := t.checkpoints().WriteManifest(ctx, next)
	root.Head = head
	return err
}

func (t *Table) buildCheckpoint(ctx context.Context, root tableRoot, objects int, plan *compaction) (*checkpoint.Manifest, error) {
	head := root.Head
	previous, err := t.readCurrent(ctx, root, keepFrames)
	if err != nil {
		return nil, err
	}
	storage := t.checkpoints()
	if err := plan.Retain(ctx, storage, root, previous); err != nil {
		return nil, err
	}
	plan.Names, err = t.segmentNames(ctx)
	if err != nil {
		return nil, err
	}
	// An empty namespace has no abandoned proposals to fence.
	if head.ID == "" && objects == 0 && len(plan.Names) == 0 {
		return nil, nil
	}
	objects -= int(root.Coverage.Parts) + plan.Extra(head, previous.Shards)
	// Once pruning drains a long pinned backlog, the next sweep can
	// retire its coverage even if nobody writes another row.
	drained := root.Last != 0 && len(plan.Names) == 0 && len(previous.Meta.Coverage) >= checkpointSegmentLimit
	if !drained && head.Unchanged(previous, plan.Names, objects) {
		return nil, nil
	}
	next := checkpoint.Manifest{ParentID: head.ID, Meta: codec.Checkpoint{SchemaHash: t.hash, MaxClock: previous.Meta.MaxClock}}
	// Keep small lists inline to avoid another round trip on small tables.
	if root.Index.ID == "" || len(plan.Names) < checkpointSegmentLimit {
		next.Meta.Coverage = plan.Names
	}
	return storage.Build(ctx, previous, next, plan.Names, t.segments())
}

func (t *Table) segmentNames(ctx context.Context) ([]string, error) { return t.segments().Names(ctx) }

// Only a newer pointer can explain a checkpoint object disappearing.
func (t *Table) retryCheckpoint(ctx context.Context, etag string, err error) (bool, error) {
	if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	_, current, checkErr := t.readCheckpointPointer(ctx)
	switch {
	case checkErr != nil:
		return false, checkErr
	case current != etag:
		return true, nil
	default:
		return false, err
	}
}

func (t *Table) mergeCheckpoint(snapshot codec.Checkpoint) error {
	t.mu.Lock()
	defer t.unlockRows()

	switch t.rowCount() {
	case 0:
		t.records = snapshot.Records
		if t.records == nil {
			t.records = make(map[string]recordState)
		}
		t.initColumns()
	default:
		for id, record := range snapshot.Records {
			current, found := t.columns.Lookup(t.records, id)
			if found {
				var err error
				record, err = checkpoint.MergeRecord(current, record, t.fields)
				if err != nil {
					return err
				}
			}
			t.putRow(id, current, record)
		}
	}
	for _, name := range snapshot.Coverage {
		// Covered names can already be pruned. Preserve the generation
		// of uploads that completed after the listing was captured.
		state := t.known[name]
		state.covered = true
		t.known[name] = state
	}
	t.observe(snapshot.MaxClock)
	return nil
}

// Delete only segments covered by the published checkpoint. Partial
// deletion is safe to retry.
func (t *Table) pruneObjects(ctx context.Context, names []string) error {
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := t.store.storage.Delete(ctx, t.key(path.Join("segments", name))); err != nil {
			return fmt.Errorf("table: delete covered segment %q: %w", name, err)
		}
	}
	return t.call(ctx, func() error {
		t.mu.Lock()
		defer t.mu.Unlock()
		for _, name := range names {
			delete(t.known, name)
		}
		return nil
	})
}

func (t *Table) readCurrent(ctx context.Context, root tableRoot, mode row.Mode) (checkpoint.Manifest, error) {
	m, err := t.checkpoints().ReadManifest(ctx, root.Head, mode)
	if err == nil && root.Coverage.ID != "" {
		m.Meta.Coverage, err = t.coverage(ctx, root)
	}
	return m, err
}
