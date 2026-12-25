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

// Build the checkpoint from durable objects only. Pruning runs separately
// after publication so a failed checkpoint leaves the original segments intact.
func (t *Table) checkpointObjects(ctx context.Context) error {
	if err := t.loadSchema(ctx); err != nil {
		return err
	}
	for attempt := 0; attempt < 16; attempt++ {
		// List before reading the pointer. After a successful CAS, any listed
		// object outside our snapshot belongs to an obsolete generation.
		candidates, err := t.store.storage.List(ctx, t.key("checkpoints"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: list checkpoint objects: %w", err)
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return err
		}
		live, err := t.retainedObjects(ctx, root)
		var next *checkpoint.Manifest
		if err == nil {
			next, err = t.buildCheckpoint(ctx, root.Head, len(candidates), live)
		}
		retry, err := t.retryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil || next == nil:
			return err
		}
		root.Head, err = t.writeManifest(ctx, *next)
		if err != nil {
			return err
		}
		advanced, err := t.publishRoot(ctx, etag, root)
		switch {
		case err != nil:
			return fmt.Errorf("table: advance checkpoint pointer: %w", err)
		case advanced:
			return t.collect(ctx, candidates, live, root.Head, next.Shards)
		case !upload.Wait(ctx, upload.Delay(attempt)):
			return ctx.Err()
		}
	}
	return errCheckpointConflict
}

type retained map[string]int

// Count retained objects outside the current generation.
func (live retained) extra(head checkpoint.Pointer, shards []checkpoint.Shard) int {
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
func (t *Table) retainedObjects(ctx context.Context, root tableRoot) (retained, error) {
	pins, err := t.readVersions(ctx, root)
	if err != nil {
		return nil, err
	}
	live := make(map[string]int)
	if root.Index.ID != "" {
		live[root.Index.ID] = int(root.Index.Parts)
	}
	for _, p := range pins {
		h := p.Head
		if h.ID == "" || live[h.ID] != 0 {
			continue
		}
		live[h.ID] = max(1, int(h.Parts))
		if h.Parts > 0 {
			m, err := t.readManifest(ctx, h, keepFrames)
			if err != nil {
				return nil, err
			}
			for _, s := range m.Shards {
				live[s.ID] = 1
			}
		}
	}
	return live, nil
}

func (t *Table) buildCheckpoint(ctx context.Context, head checkpoint.Pointer, objects int, live retained) (*checkpoint.Manifest, error) {
	previous, err := t.readManifest(ctx, head, keepFrames)
	if err != nil {
		return nil, err
	}
	names, err := t.segmentNames(ctx)
	if err != nil {
		return nil, err
	}

	objects -= live.extra(head, previous.Shards)
	if head.Unchanged(previous, names, objects) {
		return nil, nil
	}
	next := checkpoint.Manifest{ParentID: head.ID, Meta: diskCheckpoint{SchemaHash: t.hash, Coverage: names, MaxClock: previous.Meta.MaxClock}}

	// Load only ranges touched by new durable mutations. An empty table
	// and a legacy checkpoint both start with one full-range partition.
	inline := len(previous.Shards) == 0
	if inline {
		previous.Shards = []checkpoint.Shard{{End: ^uint64(0)}}
	}
	dirty := make([]map[string]recordState, len(previous.Shards))
	dirty[0] = previous.Meta.Records
	for _, name := range next.Meta.Coverage {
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
	entries, err := t.store.storage.List(ctx, t.key("segments"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list segments: %w", err)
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

// Restrict coverage to names that are safe to prune. Later pins on
// this head already exclude its covered segments. A newer checkpoint
// must also cover any of these names still present in its listing.
func (t *Table) readCheckpointVersion(ctx context.Context) (checkpoint.Manifest, bool, error) {
	for {
		root, etag, err := t.readRoot(ctx)
		if err != nil || root.Head.ID == "" {
			return checkpoint.Manifest{}, false, err
		}
		m, err := t.readManifest(ctx, root.Head, keepFrames)
		if err == nil && root.Index.ID != "" {
			var pins versions
			pins, err = t.readVersions(ctx, root)
			held := make(map[string]bool)
			for _, p := range pins {
				for _, name := range p.Segments {
					held[name] = true
				}
			}
			m.Meta.Coverage = slices.DeleteFunc(m.Meta.Coverage, func(name string) bool { return held[name] })
		}
		retry, err := t.retryCheckpoint(ctx, etag, err)
		if !retry {
			return m, true, err
		}
	}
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
func (t *Table) pruneObjects(ctx context.Context) error {
	checkpoint, found, err := t.readCheckpointVersion(ctx)
	if err != nil || !found {
		return err
	}
	entries, err := t.store.storage.List(ctx, t.key("segments"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("table: list segments for cleanup: %w", err)
	}
	deleted := make([]string, 0, len(checkpoint.Meta.Coverage))
	for _, entry := range entries {
		switch err := ctx.Err(); {
		case err != nil:
			return err
		case entry.IsDir() || !strings.HasSuffix(entry.Name(), ".bin"):
			continue
		}
		if _, covered := slices.BinarySearch(checkpoint.Meta.Coverage, entry.Name()); !covered {
			continue
		}
		if err := t.store.storage.Delete(ctx, t.key(path.Join("segments", entry.Name()))); err != nil {
			return fmt.Errorf("table: delete covered segment %q: %w", entry.Name(), err)
		}
		deleted = append(deleted, entry.Name())
	}
	return t.call(ctx, func() error {
		t.mu.Lock()
		defer t.mu.Unlock()
		for _, name := range deleted {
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

	// Coverage is owned by this decoded or newly built checkpoint.
	slices.Sort(checkpoint.Coverage)
	for i, name := range checkpoint.Coverage {
		id := strings.TrimSuffix(name, ".bin")
		if !strings.HasSuffix(name, ".bin") || validateID(id) != nil || i > 0 && checkpoint.Coverage[i-1] == name {
			return ErrInvalidSegment
		}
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
