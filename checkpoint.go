package table

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/upload"
	"github.com/tidwall/gjson"
)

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
		var plan compaction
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
		if err := t.writeCurrent(ctx, &root, *next, plan.names); err != nil {
			return nil, err
		}
		advanced, err := t.advance(ctx, etag, &root, *next, &plan)
		switch {
		case err != nil:
			return nil, fmt.Errorf("table: advance checkpoint pointer: %w", err)
		case advanced:
			return &plan, t.collect(ctx, candidates, plan.live, root.Head, next.Shards)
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
		p, err := t.writeParts(ctx, objectCoverage, names)
		if err != nil {
			return err
		}
		root.Coverage = p
	}
	head, err := t.writeManifest(ctx, next)
	root.Head = head
	return err
}

// One listing and one version index serve both checkpointing and cleanup.
type compaction struct {
	live  map[string]int
	held  map[string]bool
	names []string
}

func (plan compaction) prunable() []string {
	if len(plan.held) == 0 {
		return plan.names
	}
	return slices.DeleteFunc(plan.names, func(name string) bool { return plan.held[name] })
}

// Count retained objects outside the current generation.
func (plan compaction) extra(head checkpoint.Pointer, shards []checkpoint.Shard) int {
	live := plan.live
	if len(live) == 0 {
		return 0
	}
	n := -live[head.ID]
	for _, parts := range live {
		n += parts
	}
	for _, part := range shards {
		n -= live[part.ID]
	}
	return n
}

// Retained manifests and their shared shards are roots for the same
// sweep as the live checkpoint. Count multipart objects only once.
func (t *Table) retain(ctx context.Context, plan *compaction, root tableRoot, previous checkpoint.Manifest) error {
	plan.live = make(map[string]int)
	plan.held = nil
	if root.Index.ID == "" {
		return nil
	}
	c, err := t.readCatalog(ctx, root)
	if err != nil {
		return err
	}
	plan.held = make(map[string]bool)
	plan.live[root.Index.ID] = int(root.Index.Parts)
	// Keep only distinct object names after marking each page.
	for i, p := range c.Pages {
		plan.live[p.Data.ID] = int(p.Data.Parts)
		block, err := t.readPage(ctx, c, i)
		if err != nil {
			return err
		}
		if err := t.markVersions(ctx, plan, root.Head, previous, block); err != nil {
			return err
		}
	}
	return t.markVersions(ctx, plan, root.Head, previous, c.Tail)
}

func (t *Table) markVersions(ctx context.Context, plan *compaction, head checkpoint.Pointer, previous checkpoint.Manifest, pins versions) error {
	for _, p := range pins {
		for _, name := range p.Segments {
			plan.held[name] = true
		}
		h := p.Head
		if h.ID == "" || plan.live[h.ID] != 0 {
			continue
		}
		plan.live[h.ID] = max(1, int(h.Parts))
		if h.Parts == 0 {
			continue
		}
		m := previous
		if h != head {
			var err error
			m, err = t.readManifest(ctx, h, keepFrames)
			if err != nil {
				return err
			}
		}
		for _, s := range m.Shards {
			plan.live[s.ID] = 1
		}
	}
	return nil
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
	plan.names, err = t.segmentNames(ctx)
	if err != nil {
		return nil, err
	}
	objects -= int(root.Coverage.Parts) + plan.extra(head, previous.Shards)
	// Once pruning drains a long pinned backlog, the next sweep can
	// retire its coverage even if nobody writes another row.
	drained := root.Last != 0 && len(plan.names) == 0 && len(previous.Meta.Coverage) >= checkpointSegmentLimit
	if !drained && head.Unchanged(previous, plan.names, objects) {
		return nil, nil
	}
	next := checkpoint.Manifest{ParentID: head.ID, Meta: diskCheckpoint{SchemaHash: t.hash, MaxClock: previous.Meta.MaxClock}}
	// Keep small lists inline to avoid another round trip on small tables.
	if root.Index.ID == "" || len(plan.names) < checkpointSegmentLimit {
		next.Meta.Coverage = plan.names
	}
	return t.applySegments(ctx, previous, next, plan.names)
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
	for _, name := range names {
		if _, covered := slices.BinarySearch(previous.Meta.Coverage, name); covered {
			continue
		}
		if err := t.replaySegment(ctx, previous, &next, dirty, name); err != nil {
			return nil, err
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
func (t *Table) replaySegment(ctx context.Context, previous checkpoint.Manifest, next *checkpoint.Manifest, dirty []map[string]recordState, name string) error {
	seg, err := t.readSegment(ctx, name)
	if err != nil {
		return err
	}
	for _, m := range seg.Mutations {
		i := checkpoint.Index(previous.Shards, m.ID)
		if dirty[i] == nil {
			dirty[i], err = t.readShard(ctx, previous, i, keepFrames)
			if err != nil {
				return err
			}
		}
		if err := t.fields.applyMutation(dirty[i], m); err != nil {
			return fmt.Errorf("table: apply segment %q for checkpoint: %w", name, err)
		}
		next.Meta.MaxClock = maxStamp(next.Meta.MaxClock, m.Stamp)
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

// Only a refresh retains decoded small rows. Compaction can copy the
// existing frames of unchanged records directly to the new checkpoint.
type checkpointMode uint8

const (
	keepFrames checkpointMode = iota
	cacheRows
)

func (t *Table) readCheckpointObject(ctx context.Context, id string, mode checkpointMode) (diskCheckpoint, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("checkpoints", id+".bin")))
	if err != nil {
		return diskCheckpoint{}, fmt.Errorf("table: read checkpoint object: %w", err)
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

func (t *Table) mergeCheckpoint(checkpoint diskCheckpoint) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Checkpoints are freshly decoded, so cold tables and unseen rows can take their storage.
	switch len(t.records) {
	case 0:
		t.records = checkpoint.Records
		t.cursors = nil // Existing cursors still own their empty map.
		t.visible = 0
		for _, r := range t.records {
			if r.Exists {
				t.visible++
			}
		}
		if t.records == nil {
			t.records = make(map[string]recordState)
		}
	default:
		for id, record := range checkpoint.Records {
			current, found := t.records[id]
			if !found {
				t.track(id, current, record.Exists)
				t.records[id] = record
				continue
			}
			merged, err := mergeRecord(current, record, t.fields)
			if err != nil {
				return err
			}
			t.track(id, current, merged.Exists)
			t.records[id] = merged
		}
	}
	for _, name := range checkpoint.Coverage {
		// Covered names can already be pruned. Preserve the generation
		// of uploads that completed after the listing was captured.
		if _, known := t.known[name]; !known {
			t.known[name] = 0
		}
	}
	t.observe(checkpoint.MaxClock)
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

// A fresh checkpoint can retain the decoded bytes of a small scalar row.
// Outgoing checkpoints must keep the compressed payload until publication.
func (t *Table) validateCheckpoint(checkpoint diskCheckpoint, mode checkpointMode) error {
	if err := t.validateHeader(checkpoint); err != nil {
		return err
	}
	var buf rowBuffer
	for id, record := range checkpoint.Records {
		switch {
		case validateID(id) != nil, !validStamp(record.Existence), newer(record.Existence, checkpoint.MaxClock):
			return ErrInvalidSegment
		case len(record.Payload) == 0 && len(record.Fields) == 0:
			continue
		}
		raw, err := buf.unpack(record.Payload, t.maxRowBytes)
		if err != nil || !t.validFields(raw, record.Fields, checkpoint.MaxClock) {
			return ErrInvalidSegment
		}
		if mode == cacheRows && len(raw.data) == 0 && len(raw.json) <= max(inlineLimit, len(record.Payload)) {
			// One scratch buffer serves the entire shard. Retain only the
			// scalar rows that fit in the inline or existing frame budget.
			record.Payload = slices.Clone(raw.json)
			checkpoint.Records[id] = record
		}
	}
	return nil
}

func (t *Table) validateHeader(checkpoint diskCheckpoint) error {
	if checkpoint.SchemaHash != t.hash {
		return ErrInvalidSegment
	}

	if err := validateCoverage(checkpoint.Coverage); err != nil {
		return err
	}
	switch {
	case checkpoint.MaxClock.Physical == 0:
		if checkpoint.MaxClock != (stamp{}) || len(checkpoint.Records) != 0 {
			return ErrInvalidSegment
		}
	case !validStamp(checkpoint.MaxClock):
		return ErrInvalidSegment
	}
	return nil
}

func validateCoverage(names []string) error {
	// Coverage is owned by this decoded or newly built checkpoint.
	slices.Sort(names)
	for i, name := range names {
		id := strings.TrimSuffix(name, ".bin")
		if !strings.HasSuffix(name, ".bin") || validateID(id) != nil || i > 0 && names[i-1] == name {
			return ErrInvalidSegment
		}
	}
	return nil
}

func (t *Table) validFields(raw rowPayload, fields map[string]stamp, maxClock stamp) bool {
	if !jsontext.Value(raw.json).IsValid() {
		return false
	}
	valid, count := true, 0
	var spans []codec.Span
	gjson.Parse(codec.Borrow(raw.json)).ForEach(func(key, input gjson.Result) bool {
		field := key.String()
		marker := fields[field]
		definition := t.fields[field]
		value, ok := storedCell(input, definition, raw.data)
		if ok && definition.Kind.Binary() && input.Type == gjson.Number {
			span, ok := codec.BinaryRange(input, definition.Size, raw.data)
			if !ok {
				valid = false
				return false
			}
			spans = append(spans, span)
		}
		if !ok || !validStamp(marker) || newer(marker, maxClock) || t.validateValue(field, value) != nil {
			valid = false
			return false
		}
		count++
		return true
	})
	return valid && count == len(fields) && codec.Covers(spans, len(raw.data))
}

// mergeRecord patches the destination only for winning fields. Incoming payloads are
// immutable; current field stamps change only after the replacement is prepared.
func mergeRecord(current, incoming recordState, defs fields) (recordState, error) {
	var raw rowPayload
	source := Row{payload: incoming.Payload}
	for field, marker := range incoming.Fields {
		if old, ok := current.Fields[field]; ok && !newer(marker, old) {
			continue
		}
		doc, err := source.decode()
		if err != nil {
			return recordState{}, err
		}
		if err := raw.load(current.Payload, 0); err != nil {
			return recordState{}, err
		}
		input := codec.Lookup(doc, field)
		if !input.Exists() {
			return recordState{}, ErrInvalidSegment
		}
		// Preserve the stored literal, including dictionary indices.
		// Binary offsets must be relocated into the destination.
		value := cell{Type: column.JSON, Text: input.Raw}
		if d := defs[field]; d.Kind.Binary() {
			var ok bool
			value, ok = storedCell(input, d, source.data)
			if !ok {
				return recordState{}, ErrInvalidSegment
			}
		}
		if err := raw.patch(field, value, defs); err != nil {
			return recordState{}, err
		}
	}
	if raw.json != nil {
		current.Payload = raw.freeze(cacheRows)
		if current.Fields == nil {
			current.Fields = make(map[string]stamp, len(incoming.Fields))
		}
		for field, marker := range incoming.Fields {
			if newer(marker, current.Fields[field]) {
				current.Fields[field] = marker
			}
		}
	}
	if newer(incoming.Existence, current.Existence) {
		current.Exists, current.Existence = incoming.Exists, incoming.Existence
	}
	return current, nil
}

func maxStamp(a, b stamp) stamp {
	if newer(b, a) {
		return b
	}
	return a
}
