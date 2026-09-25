package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

// Checkpoint writes a replay snapshot built from durable objects only. Original
// segments remain available; the checkpoint reduces decoding, not listing cost.
func (t *Table) Checkpoint(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.checkpointMu.Lock()
	defer t.checkpointMu.Unlock()
	if err := t.loadSchema(ctx); err != nil {
		return err
	}
	for attempt := 0; attempt < 16; attempt++ {
		previous, found, etag, err := t.readCheckpointVersion(ctx)
		if err != nil {
			return err
		}
		checkpoint, err := t.buildCheckpoint(ctx, previous, found)
		if err != nil {
			return err
		}
		id, err := identity.New()
		if err != nil {
			return err
		}
		data, err := codec.Pack(objectCheckpoint, checkpoint)
		if err != nil {
			return fmt.Errorf("table: encode checkpoint: %w", err)
		}
		if int64(len(data)) > t.options.MaxObjectBytes {
			return ErrTooLarge
		}
		checkpointKey := t.key(path.Join("checkpoints", id+".bin"))
		_, created, err := t.store.storage.create(ctx, checkpointKey, data)
		if err != nil {
			return fmt.Errorf("table: publish checkpoint object: %w", err)
		}
		if !created {
			continue
		}
		pointerData, err := codec.Pack(objectCheckpointPointer, diskCheckpointPointer{Version: formatVersion, ID: id})
		if err != nil {
			return fmt.Errorf("table: encode checkpoint pointer: %w", err)
		}
		var advanced bool
		if found {
			_, advanced, err = t.store.storage.replace(ctx, t.key("checkpoint.bin"), etag, pointerData)
		} else {
			_, advanced, err = t.store.storage.create(ctx, t.key("checkpoint.bin"), pointerData)
		}
		if err != nil {
			return fmt.Errorf("table: advance checkpoint pointer: %w", err)
		}
		if advanced {
			return nil
		}
		if !waitRetry(ctx, retryDelay(attempt)) {
			return ctx.Err()
		}
	}
	return ErrCheckpointConflict
}

func (t *Table) buildCheckpoint(ctx context.Context, checkpoint diskCheckpoint, found bool) (diskCheckpoint, error) {
	records := make(map[string]recordState)
	previousCoverage := make(map[string]struct{})
	var maxClock stamp
	if found {
		maxClock = checkpoint.MaxClock
		for id, record := range checkpoint.Records {
			records[id] = cloneRecord(record)
		}
		for _, name := range checkpoint.Coverage {
			previousCoverage[name] = struct{}{}
		}
	}

	entries, err := t.store.storage.list(ctx, t.key("segments"))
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
		if _, ok := previousCoverage[name]; !ok {
			data, err := t.store.storage.read(ctx, t.key(path.Join("segments", name)))
			if err != nil {
				return diskCheckpoint{}, fmt.Errorf("table: read segment %q for checkpoint: %w", name, err)
			}
			var seg segment
			if err := codec.Unpack(objectSegment, data, &seg); err != nil {
				return diskCheckpoint{}, fmt.Errorf("table: decode segment %q for checkpoint: %w", name, err)
			}
			if seg.Version != formatVersion || seg.ID != strings.TrimSuffix(name, ".bin") || (seg.SchemaHash != 0 && seg.SchemaHash != t.hash) {
				return diskCheckpoint{}, fmt.Errorf("table: invalid segment %q for checkpoint", name)
			}
			if err := t.validateSegment(seg); err != nil {
				return diskCheckpoint{}, fmt.Errorf("table: validate segment %q for checkpoint: %w", name, err)
			}
			for _, mutation := range seg.Mutations {
				applyMutation(records, mutation)
				maxClock = maxStamp(maxClock, mutation.Stamp)
			}
		}
	}

	names := make([]string, 0, len(coverage))
	for name := range coverage {
		names = append(names, name)
	}
	sort.Strings(names)
	checkpoint = diskCheckpoint{Version: formatVersion, SchemaHash: t.hash, Coverage: names, MaxClock: maxClock, Records: records}
	if err := t.validateCheckpoint(checkpoint); err != nil {
		return diskCheckpoint{}, err
	}
	return checkpoint, nil
}

func (t *Table) readCheckpoint(ctx context.Context) (diskCheckpoint, bool, error) {
	checkpoint, found, _, err := t.readCheckpointVersion(ctx)
	return checkpoint, found, err
}

func (t *Table) readCheckpointVersion(ctx context.Context) (diskCheckpoint, bool, string, error) {
	data, etag, err := t.store.storage.readVersion(ctx, t.key("checkpoint.bin"))
	if errors.Is(err, fs.ErrNotExist) {
		return diskCheckpoint{}, false, "", nil
	}
	if err != nil {
		return diskCheckpoint{}, false, "", fmt.Errorf("table: read checkpoint: %w", err)
	}
	var checkpoint diskCheckpoint
	if len(data) < 6 || string(data[:4]) != "KTBL" {
		return diskCheckpoint{}, false, "", ErrInvalidSegment
	}
	switch data[5] {
	case objectCheckpoint:
		if err := codec.Unpack(objectCheckpoint, data, &checkpoint); err != nil {
			return diskCheckpoint{}, false, "", fmt.Errorf("table: decode checkpoint: %w", err)
		}
	case objectCheckpointPointer:
		var pointer diskCheckpointPointer
		if err := codec.Unpack(objectCheckpointPointer, data, &pointer); err != nil || pointer.Version != formatVersion || validateID(pointer.ID) != nil {
			return diskCheckpoint{}, false, "", ErrInvalidSegment
		}
		checkpointData, err := t.store.storage.read(ctx, t.key(path.Join("checkpoints", pointer.ID+".bin")))
		if err != nil {
			return diskCheckpoint{}, false, "", fmt.Errorf("table: read checkpoint object: %w", err)
		}
		if err := codec.Unpack(objectCheckpoint, checkpointData, &checkpoint); err != nil {
			return diskCheckpoint{}, false, "", fmt.Errorf("table: decode checkpoint object: %w", err)
		}
	default:
		return diskCheckpoint{}, false, "", ErrInvalidSegment
	}
	if err := t.validateCheckpoint(checkpoint); err != nil {
		return diskCheckpoint{}, false, "", err
	}
	return checkpoint, true, etag, nil
}

func (t *Table) loadCheckpoint(ctx context.Context) error {
	checkpoint, found, err := t.readCheckpoint(ctx)
	if err != nil || !found {
		return err
	}
	t.mu.Lock()
	for id, record := range checkpoint.Records {
		t.records[id] = mergeRecordState(t.records[id], record)
		if payload, err := encodeRowPayload(t.records[id].Fields); err == nil {
			if t.payloads == nil {
				t.payloads = make(map[string][]byte)
			}
			t.payloads[id] = payload
		}
	}
	for _, name := range checkpoint.Coverage {
		t.known[name] = struct{}{}
	}
	t.observe(checkpoint.MaxClock)
	t.mu.Unlock()
	return nil
}

// Prune removes only segments named in the currently published checkpoint.
// It is safe to retry after partial deletion; checkpoint objects remain intact.
func (t *Table) Prune(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	checkpoint, found, _, err := t.readCheckpointVersion(ctx)
	if err != nil || !found {
		return err
	}
	entries, err := t.store.storage.list(ctx, t.key("segments"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("table: list segments for cleanup: %w", err)
	}
	covered := make(map[string]struct{}, len(checkpoint.Coverage))
	for _, name := range checkpoint.Coverage {
		covered[name] = struct{}{}
	}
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
		if err := t.store.storage.delete(ctx, t.key(path.Join("segments", entry.Name()))); err != nil {
			return fmt.Errorf("table: delete covered segment %q: %w", entry.Name(), err)
		}
	}
	return nil
}

func (t *Table) validateCheckpoint(checkpoint diskCheckpoint) error {
	if checkpoint.Version != formatVersion || checkpoint.SchemaHash != t.hash {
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
	if checkpoint.MaxClock.Physical == 0 {
		if checkpoint.MaxClock != (stamp{}) || len(checkpoint.Records) != 0 {
			return ErrInvalidSegment
		}
	} else if !validStamp(checkpoint.MaxClock) {
		return ErrInvalidSegment
	}
	for id, record := range checkpoint.Records {
		if validateID(id) != nil || !validStamp(record.Existence) || newer(record.Existence, checkpoint.MaxClock) {
			return ErrInvalidSegment
		}
		for field, value := range record.Fields {
			if err := t.validateValue(field, value, value.Stamp); err != nil || newer(value.Stamp, checkpoint.MaxClock) {
				return ErrInvalidSegment
			}
		}
	}
	return nil
}

func cloneRecord(record recordState) recordState {
	copy := recordState{Exists: record.Exists, Existence: record.Existence}
	if len(record.Fields) > 0 {
		copy.Fields = make(map[string]stampedValue, len(record.Fields))
		for field, value := range record.Fields {
			copy.Fields[field] = value
		}
	}
	return copy
}

func mergeRecordState(current, incoming recordState) recordState {
	if newer(incoming.Existence, current.Existence) {
		current.Exists = incoming.Exists
		current.Existence = incoming.Existence
	}
	for field, value := range incoming.Fields {
		if current.Fields == nil {
			current.Fields = make(map[string]stampedValue)
		}
		if old, ok := current.Fields[field]; !ok || newer(value.Stamp, old.Stamp) {
			current.Fields[field] = value
		}
	}
	return current
}

func maxStamp(a, b stamp) stamp {
	if newer(b, a) {
		return b
	}
	return a
}
