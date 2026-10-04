package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"path"
	"strings"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

type objectStore interface {
	Read(context.Context, string) ([]byte, error)
	ReadVersion(context.Context, string) ([]byte, string, error)
	List(context.Context, string) ([]fs.DirEntry, error)
	Write(context.Context, string, []byte) error
	Create(context.Context, string, []byte) (string, bool, error)
	Replace(context.Context, string, string, []byte) (string, bool, error)
	Delete(context.Context, string) error
}

// Refresh merges every new immutable segment currently visible in S3 and
// records the outcome for RefreshStatus.
// Earlier merges remain visible if a later read or validation fails. Cancellation
// does not roll them back; retrying resumes from the objects already merged.
func (t *Table) Refresh(ctx context.Context) error {
	return t.runActive(ctx, func(ctx context.Context) error {
		err := t.refresh(ctx)
		t.recordRefresh(err)
		return err
	})
}

func (t *Table) refresh(ctx context.Context) error {
	// The schema is immutable and was loaded when this table was opened.
scan:
	for {
		id, found, startETag, err := t.readCheckpointPointer(ctx)
		if err != nil {
			return err
		}
		t.mu.RLock()
		merged := t.checkpoint
		t.mu.RUnlock()
		if found && id != merged {
			checkpoint, err := t.readCheckpointObject(ctx, id)
			if err != nil {
				return err
			}
			if err := t.call(ctx, func() error {
				if err := t.mergeCheckpoint(checkpoint); err != nil {
					return err
				}
				t.mu.Lock()
				t.checkpoint = id
				t.mu.Unlock()
				return nil
			}); err != nil {
				return err
			}
		}
		entries, err := t.store.storage.List(ctx, t.key("segments"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: list segments: %w", err)
		}
		known := make(map[string]struct{}, len(entries))
		for _, entry := range entries {
			switch err := ctx.Err(); {
			case err != nil:
				return err
			case entry.IsDir():
				continue
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".bin") {
				continue
			}
			known[name] = struct{}{}
			if t.segmentKnown(name) {
				continue
			}
			data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
			switch {
			case errors.Is(err, fs.ErrNotExist):
				switch _, _, currentETag, checkpointErr := t.readCheckpointPointer(ctx); {
				case checkpointErr != nil:
					return checkpointErr
				case currentETag != startETag:
					continue scan
				}
				return fmt.Errorf("table: read segment %q: %w", name, err)
			case err != nil:
				return fmt.Errorf("table: read segment %q: %w", name, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var seg segment
			switch err := codec.Unpack(objectSegment, data, &seg); {
			case err != nil:
				return fmt.Errorf("table: decode segment %q: %w", name, err)
			case seg.ID != strings.TrimSuffix(name, ".bin"):
				return fmt.Errorf("table: unsupported segment %q", name)
			case seg.SchemaHash != t.hash:
				return fmt.Errorf("table: segment %q has a different schema", name)
			}
			if err := t.validateSegment(seg); err != nil {
				return fmt.Errorf("table: validate segment %q: %w", name, err)
			}
			if err := t.call(ctx, func() error {
				t.mu.Lock()
				defer t.mu.Unlock()
				for _, m := range seg.Mutations {
					if err := t.apply(m); err != nil {
						return fmt.Errorf("table: apply segment %q: %w", name, err)
					}
					t.observe(m.Stamp)
				}
				t.known[name] = struct{}{}
				return nil
			}); err != nil {
				return err
			}
		}
		_, _, endETag, err := t.readCheckpointPointer(ctx)
		switch {
		case err != nil:
			return err
		case startETag == endETag:
			return t.call(ctx, func() error {
				t.mu.Lock()
				t.known = known
				t.mu.Unlock()
				return nil
			})
		}
	}
}

// RefreshStatus reports the last successful load or refresh time and the latest
// attempted merge's error. Calls rejected before loading or merging leave it unchanged.
func (t *Table) RefreshStatus() (time.Time, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.lastRefresh, t.refreshErr
}

func (t *Table) recordRefresh(err error) {
	if errors.Is(err, context.Canceled) && t.store.state.Load() != storeOpen {
		return
	}
	t.mu.Lock()
	t.refreshErr = err
	if err == nil {
		t.lastRefresh = time.Now()
	}
	t.mu.Unlock()
}

func (t *Table) segmentKnown(name string) bool {
	t.mu.RLock()
	_, known := t.known[name]
	t.mu.RUnlock()
	return known
}

func (t *Table) validateSegment(seg segment) error {
	if !identity.Valid(seg.ID) || len(seg.Mutations) == 0 {
		return ErrInvalidSegment
	}
	for _, m := range seg.Mutations {
		if err := t.validateMutation(m); err != nil {
			return err
		}
	}
	return nil
}

func (t *Table) validateMutation(m mutation) error {
	switch {
	case validateID(m.ID) != nil || !validStamp(m.Stamp) || m.Existence > existenceDeleted,
		m.Field != "" && len(m.Values) != 0 || m.Existence == existenceUnchanged && m.Field == "" && len(m.Values) == 0,
		m.Field == "" && m.Value != (cell{}):
		return ErrInvalidSegment
	case m.Field != "":
		if err := t.validateValue(m.Field, m.Value); err != nil {
			return err
		}
	}
	for field, value := range m.Values {
		if err := t.validateValue(field, value); err != nil {
			return err
		}
	}
	return nil
}

func (t *Table) validateValue(id string, value cell) error {
	field, ok := t.schema[id]
	if !ok || value.Type != field {
		return ErrInvalidSegment
	}
	switch value.Type {
	case TypeText, TypeSelect:
		switch {
		case value.Number != 0 || value.Date != 0:
			return ErrInvalidSegment
		case t.store != nil && t.store.options.MaxValueBytes > 0 && len(value.Text) > t.store.options.MaxValueBytes:
			return ErrInvalidSegment
		}
	case TypeNumber:
		if math.IsNaN(value.Number) || math.IsInf(value.Number, 0) || value.Text != "" || value.Date != 0 {
			return ErrInvalidSegment
		}
	case TypeDate:
		if value.Text != "" || value.Number != 0 {
			return ErrInvalidSegment
		}
	default:
		return ErrInvalidSegment
	}
	return nil
}

func validStamp(s stamp) bool {
	return s.Physical > 0 && identity.Valid(s.Actor)
}

func (t *Table) prepare(items []queued) (batch, error) {
	newID := identity.New
	if t.store.newSegmentID != nil {
		newID = t.store.newSegmentID
	}
	id, err := newID()
	if err != nil {
		return batch{}, err
	}
	mutations := make([]mutation, len(items))
	for i := range items {
		mutations[i] = items[i].mutation
	}
	seg := segment{ID: id, SchemaHash: t.hash, Mutations: mutations}
	encode := t.store.encodeSegment
	if encode == nil {
		encode = func(seg segment) ([]byte, error) { return codec.Pack(objectSegment, seg) }
	}
	data, err := encode(seg)
	switch {
	case err != nil:
		return batch{}, err
	case int64(len(data)) > t.batchLimit():
		return batch{}, ErrTooLarge
	}
	return batch{key: path.Join(t.key("segments"), id+".bin"), data: data, items: items}, nil
}

func (t *Table) prepareBatches(items []queued) ([]batch, error) {
	limit := t.batchLimit()
	var batches []batch
	start, size := 0, int64(0)
	for end, item := range items {
		if end > start && size+item.size+batchOverhead > limit {
			var err error
			batches, err = t.appendBatches(batches, items[start:end:end])
			if err != nil {
				return nil, err
			}
			start, size = end, 0
		}
		size += item.size
	}
	if start < len(items) {
		var err error
		batches, err = t.appendBatches(batches, items[start:len(items):len(items)])
		if err != nil {
			return nil, err
		}
	}
	return batches, nil
}

func (t *Table) appendBatches(batches []batch, items []queued) ([]batch, error) {
	b, err := t.prepare(items)
	switch {
	case err == nil:
		return append(batches, b), nil
	case !errors.Is(err, ErrTooLarge) || len(items) == 1:
		return nil, err
	}
	mid := len(items) / 2
	batches, err = t.appendBatches(batches, items[:mid:mid])
	if err != nil {
		return nil, err
	}
	return t.appendBatches(batches, items[mid:])
}

func (t *Table) loadSchema(ctx context.Context) error {
	schema, err := t.store.readSchema(ctx, t.id)
	switch {
	case err != nil:
		return err
	case !maps.Equal(schema, t.schema):
		return ErrInvalidSchema
	}
	return nil
}

func (s *Store) readSchema(ctx context.Context, id string) (Schema, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := s.storage.Read(ctx, s.key(id, "schema.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, ErrNotFound
	case err != nil:
		return nil, fmt.Errorf("table: read schema: %w", err)
	}
	return decodeSchemaObject(data)
}

func decodeSchemaObject(data []byte) (Schema, error) {
	var schema Schema
	if err := codec.Unpack(objectSchema, data, &schema); err != nil {
		return nil, fmt.Errorf("table: decode schema: %w", err)
	}
	if err := schema.validate(); err != nil {
		return nil, err
	}
	return schema, nil
}

func (s *Store) key(id, suffix string) string {
	return path.Join(s.prefix, "tables", id, suffix)
}

func (t *Table) key(suffix string) string {
	return t.store.key(t.id, suffix)
}

func (t *Table) mutationFits(m mutation) bool {
	seg := segment{ID: "xxxxxxxxxxxxxxxxxxxxxx", SchemaHash: t.hash, Mutations: []mutation{m}}
	data, err := codec.Pack(objectSegment, seg)
	return err == nil && int64(len(data)) <= t.batchLimit()
}

func (t *Table) batchLimit() int64 {
	return min(t.store.options.MaxBatchBytes, t.store.options.MaxObjectBytes)
}
