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

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/upload"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Checkpoint writes a replay snapshot built from durable objects only. Original
// segments remain available until Prune. Superseded checkpoint objects are
// collected after publication. A cleanup error can follow a successful publish.
// It returns ErrCheckpointConflict when concurrent checkpoints keep replacing
// the published pointer; the call is safe to retry.
func (t *Table) Checkpoint(ctx context.Context) error {
	return t.runActive(ctx, t.checkpointObjects)
}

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
		head, found, etag, err := t.readCheckpointPointer(ctx)
		if err != nil {
			return err
		}
		next, err := t.buildCheckpoint(ctx, head, len(candidates))
		retry, err := t.retryCheckpoint(ctx, etag, err)
		if retry {
			continue
		}
		if err != nil || next == nil {
			return err
		}
		pointer, data, err := t.writeManifest(ctx, *next)
		if err != nil {
			return err
		}
		var advanced bool
		if found {
			_, advanced, err = t.store.storage.Replace(ctx, t.key("checkpoint.bin"), etag, data)
		} else {
			_, advanced, err = t.store.storage.Create(ctx, t.key("checkpoint.bin"), data)
		}
		switch {
		case err != nil:
			return fmt.Errorf("table: advance checkpoint pointer: %w", err)
		case advanced:
			return t.collect(ctx, candidates, pointer, next.Shards)
		case !upload.Wait(ctx, upload.Delay(attempt)):
			return ctx.Err()
		}
	}
	return ErrCheckpointConflict
}

func (t *Table) buildCheckpoint(ctx context.Context, head checkpointPointer, objects int) (*manifest, error) {
	previous, err := t.readManifest(ctx, head)
	if err != nil {
		return nil, err
	}
	names, err := t.segmentNames(ctx)
	if err != nil {
		return nil, err
	}

	// A retry after an interrupted publication must still fence orphaned
	// objects with a fresh CAS, even when the rows have not changed.
	expected := max(1, int(head.Parts)) + len(previous.Shards)
	if head.ID != "" && objects == expected && (len(names) == 0 || slices.Equal(names, previous.Meta.Coverage)) {
		return nil, nil
	}
	next := manifest{ParentID: head.ID, Meta: diskCheckpoint{SchemaHash: t.hash, Coverage: names, MaxClock: previous.Meta.MaxClock}}

	// Load only ranges touched by new durable mutations. An empty table
	// and a legacy checkpoint both start with one full-range partition.
	shards := previous.Shards
	if len(shards) == 0 {
		shards = []shard{{End: ^uint64(0)}}
	}
	dirty := make([]map[string]recordState, len(shards))
	dirty[0] = previous.Meta.Records
	for _, name := range names {
		if _, covered := slices.BinarySearch(previous.Meta.Coverage, name); covered {
			continue
		}
		seg, err := t.readSegment(ctx, name)
		if err != nil {
			return nil, err
		}
		for _, m := range seg.Mutations {
			i := shardIndex(shards, m.ID)
			if dirty[i] == nil {
				dirty[i], err = t.readShard(ctx, previous, i)
				if err != nil {
					return nil, err
				}
			}
			if err := t.fields.applyMutation(dirty[i], m); err != nil {
				return nil, fmt.Errorf("table: apply segment %q for checkpoint: %w", name, err)
			}
			next.Meta.MaxClock = maxStamp(next.Meta.MaxClock, m.Stamp)
		}
	}
	for i, part := range shards {
		if dirty[i] == nil {
			next.Shards = append(next.Shards, part)
			continue
		}
		if err := t.writeShard(ctx, &next, part.End, dirty[i], len(previous.Shards) == 0); err != nil {
			return nil, err
		}
	}
	return &next, nil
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

func (t *Table) readCheckpointVersion(ctx context.Context) (manifest, bool, string, error) {
	for {
		head, found, etag, err := t.readCheckpointPointer(ctx)
		if err != nil || !found {
			return manifest{}, found, etag, err
		}
		m, err := t.readManifest(ctx, head)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		if !retry {
			return m, true, etag, err
		}
	}
}

// Only a newer pointer can explain a checkpoint object disappearing.
func (t *Table) retryCheckpoint(ctx context.Context, etag string, err error) (bool, error) {
	if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	_, _, current, checkErr := t.readCheckpointPointer(ctx)
	switch {
	case checkErr != nil:
		return false, checkErr
	case current != etag:
		return true, nil
	default:
		return false, err
	}
}

func (t *Table) readCheckpointObject(ctx context.Context, id string) (diskCheckpoint, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("checkpoints", id+".bin")))
	if err != nil {
		return diskCheckpoint{}, fmt.Errorf("table: read checkpoint object: %w", err)
	}
	var checkpoint diskCheckpoint
	if err := codec.Unpack(objectCheckpoint, data, &checkpoint); err != nil {
		return diskCheckpoint{}, fmt.Errorf("table: decode checkpoint object: %w", err)
	}
	if err := t.validateCheckpoint(checkpoint); err != nil {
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
		t.known[name] = struct{}{}
	}
	t.observe(checkpoint.MaxClock)
	return nil
}

// Prune removes only segments named in the currently published checkpoint.
// It is safe to retry after partial deletion; checkpoint objects remain intact.
func (t *Table) Prune(ctx context.Context) error {
	return t.runActive(ctx, t.pruneObjects)
}

func (t *Table) pruneObjects(ctx context.Context) error {
	checkpoint, found, _, err := t.readCheckpointVersion(ctx)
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

func (t *Table) validateCheckpoint(checkpoint diskCheckpoint) error {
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
	for id, record := range checkpoint.Records {
		switch {
		case validateID(id) != nil || !validStamp(record.Existence) || newer(record.Existence, checkpoint.MaxClock):
			return ErrInvalidSegment
		case len(record.Payload) == 0:
			if len(record.Fields) != 0 {
				return ErrInvalidSegment
			}
			continue
		}
		raw, err := decompressRowPayload(record.Payload, t.maxRowBytes)
		if err != nil || !jsontext.Value(raw.json).IsValid() {
			return ErrInvalidSegment
		}
		valid, count := true, 0
		var spans []binarySpan
		gjson.ParseBytes(raw.json).ForEach(func(key, input gjson.Result) bool {
			field := key.String()
			marker, exists := record.Fields[field]
			definition, defined := t.fields[field]
			value, ok := storedCell(input, definition, raw.data)
			if ok && definition.kind.binary() && input.Type == gjson.Number {
				span, _ := binaryRange(input, definition.size, raw.data)
				spans = append(spans, span)
			}
			if !exists || !defined || !ok || !validStamp(marker) || newer(marker, checkpoint.MaxClock) || t.validateValue(field, value) != nil {
				valid = false
				return false
			}
			count++
			return true
		})
		if !valid || count != len(record.Fields) || !coversBinary(spans, len(raw.data)) {
			return ErrInvalidSegment
		}
	}
	return nil
}

// mergeRecord patches the destination only for winning fields. Incoming payloads are
// immutable; current field stamps change only after the replacement is prepared.
func mergeRecord(current, incoming recordState, defs fields) (recordState, error) {
	var raw, source rowPayload
	for field, marker := range incoming.Fields {
		if old, ok := current.Fields[field]; ok && !newer(marker, old) {
			continue
		}
		var err error
		if source.json == nil {
			if source, err = decompressRowPayload(incoming.Payload, 0); err != nil {
				return recordState{}, err
			}
		}
		if err = raw.load(current.Payload); err != nil {
			return recordState{}, err
		}
		value := gjson.GetBytes(source.json, jsonPath(field))
		if !value.Exists() {
			return recordState{}, ErrInvalidSegment
		}
		if d := defs[field]; d.kind.binary() {
			c, ok := storedCell(value, d, source.data)
			if !ok {
				return recordState{}, ErrInvalidSegment
			}
			err = raw.patch(field, c, defs)
		} else {
			raw.json, err = sjson.SetRawBytesOptions(raw.json, jsonPath(field), []byte(value.Raw), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
		}
		if err != nil {
			return recordState{}, err
		}
	}
	if raw.json != nil {
		current.Payload = raw.compress()
	}
	if newer(incoming.Existence, current.Existence) {
		current.Exists, current.Existence = incoming.Exists, incoming.Existence
	}
	for field, marker := range incoming.Fields {
		if old, ok := current.Fields[field]; !ok || newer(marker, old) {
			if current.Fields == nil {
				current.Fields = make(map[string]stamp)
			}
			current.Fields[field] = marker
		}
	}
	return current, nil
}

func maxStamp(a, b stamp) stamp {
	if newer(b, a) {
		return b
	}
	return a
}
