package table

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/upload"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Checkpoint writes a replay snapshot built from durable objects only. Original
// segments remain available; the checkpoint reduces decoding, not listing cost.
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
		previous, found, etag, err := t.readCheckpointVersion(ctx)
		if err != nil {
			return err
		}
		checkpoint, err := t.buildCheckpoint(ctx, previous)
		if err != nil {
			return err
		}
		id, err := identity.New()
		if err != nil {
			return err
		}
		data, err := codec.Pack(objectCheckpoint, checkpoint)
		switch {
		case err != nil:
			return fmt.Errorf("table: encode checkpoint: %w", err)
		case int64(len(data)) > t.store.options.MaxObjectBytes:
			return ErrTooLarge
		}
		checkpointKey := t.key(path.Join("checkpoints", id+".bin"))
		_, created, err := t.store.storage.Create(ctx, checkpointKey, data)
		switch {
		case err != nil:
			return fmt.Errorf("table: publish checkpoint object: %w", err)
		case !created:
			continue
		}
		pointerData, err := codec.Pack(objectCheckpointPointer, id)
		if err != nil {
			return fmt.Errorf("table: encode checkpoint pointer: %w", err)
		}
		var advanced bool
		switch {
		case found:
			_, advanced, err = t.store.storage.Replace(ctx, t.key("checkpoint.bin"), etag, pointerData)
		default:
			_, advanced, err = t.store.storage.Create(ctx, t.key("checkpoint.bin"), pointerData)
		}
		switch {
		case err != nil:
			return fmt.Errorf("table: advance checkpoint pointer: %w", err)
		case advanced:
			return nil
		case !upload.Wait(ctx, upload.Delay(attempt)):
			return ctx.Err()
		}
	}
	return ErrCheckpointConflict
}

func (t *Table) buildCheckpoint(ctx context.Context, checkpoint diskCheckpoint) (diskCheckpoint, error) {
	// This checkpoint was freshly decoded for this attempt; take ownership.
	records := checkpoint.Records
	if records == nil {
		records = make(map[string]recordState)
	}
	previousCoverage := make(map[string]struct{})
	for _, name := range checkpoint.Coverage {
		previousCoverage[name] = struct{}{}
	}
	maxClock := checkpoint.MaxClock

	entries, err := t.store.storage.List(ctx, t.key("segments"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return diskCheckpoint{}, fmt.Errorf("table: list segments for checkpoint: %w", err)
	}
	// Records carry history forward; refresh coverage from the current segment listing.
	coverage := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return diskCheckpoint{}, err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".bin") {
			continue
		}
		name := entry.Name()
		coverage[name] = struct{}{}
		if _, ok := previousCoverage[name]; ok {
			continue
		}
		data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
		if err != nil {
			return diskCheckpoint{}, fmt.Errorf("table: read segment %q for checkpoint: %w", name, err)
		}
		var seg segment
		switch err := codec.Unpack(objectSegment, data, &seg); {
		case err != nil:
			return diskCheckpoint{}, fmt.Errorf("table: decode segment %q for checkpoint: %w", name, err)
		case seg.ID != strings.TrimSuffix(name, ".bin") || (seg.SchemaHash != t.hash):
			return diskCheckpoint{}, fmt.Errorf("table: invalid segment %q for checkpoint", name)
		}
		if err := t.validateSegment(seg); err != nil {
			return diskCheckpoint{}, fmt.Errorf("table: validate segment %q for checkpoint: %w", name, err)
		}
		for _, mutation := range seg.Mutations {
			if err := applyMutation(records, mutation); err != nil {
				return diskCheckpoint{}, fmt.Errorf("table: apply segment %q for checkpoint: %w", name, err)
			}
			maxClock = maxStamp(maxClock, mutation.Stamp)
		}
	}

	names := make([]string, 0, len(coverage))
	for name := range coverage {
		names = append(names, name)
	}
	sort.Strings(names)
	checkpoint = diskCheckpoint{SchemaHash: t.hash, Coverage: names, MaxClock: maxClock, Records: records}
	if err := t.validateCheckpoint(checkpoint); err != nil {
		return diskCheckpoint{}, err
	}
	return checkpoint, nil
}

func (t *Table) readCheckpointVersion(ctx context.Context) (diskCheckpoint, bool, string, error) {
	id, found, etag, err := t.readCheckpointPointer(ctx)
	if err != nil || !found {
		return diskCheckpoint{}, found, etag, err
	}
	checkpoint, err := t.readCheckpointObject(ctx, id)
	return checkpoint, true, etag, err
}

func (t *Table) readCheckpointPointer(ctx context.Context) (string, bool, string, error) {
	data, etag, err := t.store.storage.ReadVersion(ctx, t.key("checkpoint.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "", false, "", nil
	case err != nil:
		return "", false, "", fmt.Errorf("table: read checkpoint: %w", err)
	}
	var id string
	if err := codec.Unpack(objectCheckpointPointer, data, &id); err != nil || validateID(id) != nil {
		return "", false, "", ErrInvalidSegment
	}
	return id, true, etag, nil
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
	for id, record := range checkpoint.Records {
		merged, err := mergeRecordState(t.records[id], record)
		if err != nil {
			return err
		}
		t.records[id] = merged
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
	covered := make(map[string]struct{}, len(checkpoint.Coverage))
	for _, name := range checkpoint.Coverage {
		covered[name] = struct{}{}
	}
	deleted := make([]string, 0, len(covered))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".bin") {
			continue
		}
		if _, ok := covered[entry.Name()]; !ok {
			continue
		}
		if err := t.store.storage.Delete(ctx, t.key(path.Join("segments", entry.Name()))); err != nil {
			return fmt.Errorf("table: delete covered segment %q: %w", entry.Name(), err)
		}
		deleted = append(deleted, entry.Name())
	}
	return t.merge(ctx, func() error {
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
	coverage := make(map[string]struct{}, len(checkpoint.Coverage))
	for _, name := range checkpoint.Coverage {
		id := strings.TrimSuffix(name, ".bin")
		if !strings.HasSuffix(name, ".bin") || validateID(id) != nil {
			return ErrInvalidSegment
		}
		if _, exists := coverage[name]; exists {
			return ErrInvalidSegment
		}
		coverage[name] = struct{}{}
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
		if validateID(id) != nil || !validStamp(record.Existence) || newer(record.Existence, checkpoint.MaxClock) {
			return ErrInvalidSegment
		}
		if len(record.Payload) == 0 {
			if len(record.Fields) != 0 {
				return ErrInvalidSegment
			}
			continue
		}
		raw, err := decompressRowPayload(record.Payload, t.store.options.MaxObjectBytes)
		if err != nil || !jsontext.Value(raw).IsValid() {
			return ErrInvalidSegment
		}
		valid, count := true, 0
		gjson.ParseBytes(raw).ForEach(func(key, input gjson.Result) bool {
			field := key.String()
			marker, exists := record.Fields[field]
			definition, defined := t.schema[field]
			value, ok := cellFromGJSON(input, definition.Type)
			if !exists || !defined || !ok || !validStamp(marker) || newer(marker, checkpoint.MaxClock) || t.validateValue(field, value) != nil {
				valid = false
				return false
			}
			count++
			return true
		})
		if !valid || count != len(record.Fields) {
			return ErrInvalidSegment
		}
	}
	return nil
}

// mergeRecordState patches JSON only for winning fields. Incoming payloads are
// immutable; current field stamps change only after the replacement is prepared.
func mergeRecordState(current, incoming recordState) (recordState, error) {
	var raw, source []byte
	for field, marker := range incoming.Fields {
		if old, ok := current.Fields[field]; ok && !newer(marker, old) {
			continue
		}
		var err error
		if source == nil {
			if source, err = decompressRowPayload(incoming.Payload, 0); err != nil {
				return recordState{}, err
			}
		}
		switch {
		case raw == nil && len(current.Payload) == 0:
			raw = []byte("{}")
		case raw == nil:
			if raw, err = decompressRowPayload(current.Payload, 0); err != nil {
				return recordState{}, err
			}
		}
		value := gjson.GetBytes(source, jsonPath(field))
		if !value.Exists() {
			return recordState{}, ErrInvalidSegment
		}
		raw, err = sjson.SetRawBytesOptions(raw, jsonPath(field), []byte(value.Raw), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
		if err != nil {
			return recordState{}, err
		}
	}
	if raw != nil {
		current.Payload = codec.Compress(raw)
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
