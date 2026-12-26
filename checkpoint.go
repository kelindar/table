package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/version"
)

const objectCheckpoint = checkpoint.ObjectRows

type diskCheckpoint = codec.Checkpoint

// A stale read and a rejected conditional write both mean another writer
// advanced the root. Back off before rebuilding either kind of publication.
func publicationAttempt(ctx context.Context, attempt int) error {
	switch {
	case attempt >= 40:
		return errCheckpointConflict
	case attempt == 0 || upload.Wait(ctx, upload.Delay(attempt-1)):
		return nil
	default:
		return ctx.Err()
	}
}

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
		candidates, err := t.list(ctx, "checkpoints")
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
			return &plan, t.collect(ctx, candidates, plan.Live, root.Head, next.Shards)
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
	err = t.retain(ctx, plan, *root, next)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return true, err
}

// Coverage includes segments held by older pins. Keeping it in every
// historical manifest would repeat those names once per generation.
// Only the current root needs the list for replay and pruning.
func (t *Table) writeCurrent(ctx context.Context, root *tableRoot, next checkpoint.Manifest, names []string) error {
	root.Coverage = checkpoint.Pointer{}
	if len(next.Meta.Coverage) == 0 && len(names) > 0 {
		p, err := t.writeParts(ctx, version.CoverageTag, names)
		if err != nil {
			return err
		}
		root.Coverage = p
	}
	head, err := t.writeManifest(ctx, next)
	root.Head = head
	return err
}

func (t *Table) buildCheckpoint(ctx context.Context, root tableRoot, objects int, plan *compaction) (*checkpoint.Manifest, error) {
	head := root.Head
	previous, err := t.readCurrent(ctx, root, keepFrames)
	if err != nil {
		return nil, err
	}
	if err := t.retain(ctx, plan, root, previous); err != nil {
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
	next := checkpoint.Manifest{ParentID: head.ID, Meta: diskCheckpoint{SchemaHash: t.hash, MaxClock: previous.Meta.MaxClock}}
	// Keep small lists inline to avoid another round trip on small tables.
	if root.Index.ID == "" || len(plan.Names) < checkpointSegmentLimit {
		next.Meta.Coverage = plan.Names
	}
	return t.applySegments(ctx, previous, next, plan.Names)
}

func (t *Table) applySegments(ctx context.Context, previous checkpoint.Manifest, next checkpoint.Manifest, names []string) (*checkpoint.Manifest, error) {
	// Load only ranges touched by new durable mutations. An empty table
	// and a legacy checkpoint both start with one full-range partition.
	inline := len(previous.Shards) == 0
	if inline {
		previous.Shards = []checkpoint.Shard{{End: ^uint64(0)}}
	}
	dirty := make([]map[string]recordState, len(previous.Shards))
	dirty[0] = previous.Meta.Records
	var pending []string
	for _, name := range names {
		if _, covered := slices.BinarySearch(previous.Meta.Coverage, name); !covered {
			pending = append(pending, name)
		}
	}
	for batch := range slices.Chunk(pending, maxShardReads) {
		segments, err := readBatch(ctx, len(batch), func(ctx context.Context, i int) (segment, error) {
			return t.readSegment(ctx, batch[i])
		})
		if err != nil {
			return nil, err
		}
		for _, seg := range segments {
			if err := t.replaySegment(ctx, previous, &next, dirty, seg); err != nil {
				return nil, err
			}
		}
	}
	for i, part := range previous.Shards {
		if dirty[i] == nil {
			next.Shards = append(next.Shards, part)
			continue
		}
		checkpoint.Frame(dirty[i])
		if err := t.writeShard(ctx, &next, part.End, dirty[i], inline); err != nil {
			return nil, err
		}
	}
	return &next, nil
}

// Load each affected shard once, leaving untouched ranges for reuse.
func (t *Table) replaySegment(ctx context.Context, previous checkpoint.Manifest, next *checkpoint.Manifest, dirty []map[string]recordState, seg segment) error {
	var err error
	for _, m := range seg.Mutations {
		i := checkpoint.Index(previous.Shards, m.ID)
		if dirty[i] == nil {
			dirty[i], err = t.readShard(ctx, previous, i, keepFrames)
			if err != nil {
				return err
			}
		}
		if err := m.Apply(dirty[i], t.fields); err != nil {
			return fmt.Errorf("table: apply segment %q for checkpoint: %w", seg.ID+".bin", err)
		}
		if m.Stamp.Newer(next.Meta.MaxClock) {
			next.Meta.MaxClock = m.Stamp
		}
	}
	return nil
}

func (t *Table) segmentNames(ctx context.Context) ([]string, error) {
	entries, err := t.list(ctx, "segments")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		switch err := ctx.Err(); {
		case err != nil:
			return nil, err
		case entry.IsDir() || !strings.HasSuffix(entry.Name(), ".bin"):
			continue
		}
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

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

func (t *Table) readCheckpointObject(ctx context.Context, id string, mode row.Mode) (diskCheckpoint, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("checkpoints", id+".bin")))
	if err != nil {
		return diskCheckpoint{}, fmt.Errorf("table: read checkpoint object: %w", err)
	}
	if len(data) > 5 && data[5] == checkpoint.ObjectColumns {
		return checkpoint.UnpackColumns(data, t.fields, t.hash, t.maxValueBytes())
	}
	var checkpoint diskCheckpoint
	if err := codec.Unpack(objectCheckpoint, data, &checkpoint); err != nil {
		return diskCheckpoint{}, fmt.Errorf("table: decode checkpoint object: %w", err)
	}
	if err := t.validateCheckpoint(checkpoint, mode); err != nil {
		return diskCheckpoint{}, err
	}
	return checkpoint, nil
}

func (t *Table) mergeCheckpoint(snapshot diskCheckpoint) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	switch len(t.records) {
	case 0:
		t.adoptRecords(snapshot.Records)
	default:
		for id, record := range snapshot.Records {
			current, found := t.records[id]
			if found {
				var err error
				record, err = checkpoint.MergeRecord(current, record, t.fields)
				if err != nil {
					return err
				}
			}
			t.track(id, current, record.Exists)
			t.records[id] = record
			t.indexRow(id, current.Base, record)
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

// An empty table can take ownership of the freshly decoded checkpoint map.
func (t *Table) adoptRecords(records map[string]recordState) {
	t.records = records
	t.cursors = nil // Existing cursors still own their empty map.
	t.visible = 0
	indexed := len(t.records) >= blockRows
	for _, r := range t.records {
		indexed = indexed || r.Base != nil
		if r.Exists {
			t.visible++
		}
	}
	if indexed {
		t.initColumns()
	}
	if t.records == nil {
		t.records = make(map[string]recordState)
	}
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

func (t *Table) validateCheckpoint(c diskCheckpoint, mode row.Mode) error {
	if err := checkpoint.ValidateHeader(c, t.hash); err != nil {
		return err
	}
	return checkpoint.ValidateRows(c, t.fields, t.maxRowBytes, t.maxValueBytes(), mode)
}
