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
	"golang.org/x/sync/errgroup"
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
scan:
	for {
		// List before reading the pointer: a segment already pruned from this
		// listing must be represented by the snapshot we are about to read.
		entries, err := t.store.storage.List(ctx, t.key("segments"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: list segments: %w", err)
		}
		head, found, etag, err := t.readCheckpointPointer(ctx)
		if err != nil {
			return err
		}
		changed := found && head.ID != t.checkpoint
		if changed {
			t.pollDelay = 0
			retry, err := t.retryCheckpoint(ctx, etag, t.refreshCheckpoint(ctx, head))
			if retry {
				continue
			}
			if err != nil {
				return err
			}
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
			t.pollDelay = 0
			seg, err := t.readSegment(ctx, name)

			// The listing may predate more than one round of pruning.
			if changed && errors.Is(err, fs.ErrNotExist) {
				continue scan
			}
			retry, err := t.retryCheckpoint(ctx, etag, err)
			if retry {
				continue scan
			}
			if err != nil {
				return err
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
		return t.call(ctx, func() error {
			t.mu.Lock()
			t.known = known
			t.mu.Unlock()
			return nil
		})
	}
}

func (t *Table) readSegment(ctx context.Context, name string) (segment, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
	if err != nil {
		return segment{}, fmt.Errorf("table: read segment %q: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return segment{}, err
	}
	var seg segment
	switch err := codec.Unpack(objectSegment, data, &seg); {
	case err != nil:
		return segment{}, fmt.Errorf("table: decode segment %q: %w", name, err)
	case seg.ID != strings.TrimSuffix(name, ".bin") || seg.SchemaHash != t.hash:
		return segment{}, fmt.Errorf("table: invalid segment %q: %w", name, ErrInvalidSegment)
	}
	if err := t.validateSegment(seg); err != nil {
		return segment{}, fmt.Errorf("table: validate segment %q: %w", name, err)
	}
	return seg, nil
}

func (t *Table) refreshCheckpoint(ctx context.Context, head checkpointPointer) error {
	m, err := t.readManifest(ctx, head)
	if err != nil {
		return err
	}
	var merged map[string]struct{}
	if len(m.Shards) > 0 {
		merged = make(map[string]struct{}, len(m.Shards))
	}
	for _, s := range m.Shards {
		merged[s.ID] = struct{}{}
	}
	if len(m.Shards) > 0 && !t.coversCheckpoint(m) {
		if err := t.mergeShards(ctx, m); err != nil {
			return err
		}
	}
	if err := t.call(ctx, func() error { return t.mergeCheckpoint(m.Meta) }); err != nil {
		return err
	}
	// Serialized by the storage gate. Only cache a fully merged generation.
	t.checkpoint, t.shards = head.ID, merged
	return nil
}

// Coverage includes every segment added to the parent. A skipped generation
// or a forgotten segment after pruning requires the normal shard merge.
func (t *Table) coversCheckpoint(m manifest) bool {
	if m.ParentID == "" || m.ParentID != t.checkpoint {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, name := range m.Meta.Coverage {
		if _, ok := t.known[name]; !ok {
			return false
		}
	}
	return true
}

const maxShardReads = 4

func (t *Table) mergeShards(ctx context.Context, m manifest) error {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(maxShardReads)
	for i, s := range m.Shards {
		if ctx.Err() != nil {
			break
		}
		if _, ok := t.shards[s.ID]; ok {
			continue
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			records, err := t.readShard(ctx, m, i)
			if err != nil {
				return err
			}
			return t.call(ctx, func() error {
				return t.mergeCheckpoint(diskCheckpoint{Records: records, MaxClock: m.Meta.MaxClock})
			})
		})
	}
	return group.Wait()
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
	for i := range seg.Mutations {
		if err := t.validateMutation(&seg.Mutations[i]); err != nil {
			return err
		}
	}
	return nil
}

// Normalize old Base64 cells in the owned segment or WAL entry before replay.
func (t *Table) validateMutation(m *mutation) error {
	switch {
	case validateID(m.ID) != nil || !validStamp(m.Stamp) || m.Existence > existenceDeleted,
		m.Field != "" && len(m.Values) != 0 || m.Existence == existenceUnchanged && m.Field == "" && len(m.Values) == 0,
		m.Field == "" && m.Value != (cell{}):
		return ErrInvalidSegment
	case m.Field != "":
		if err := t.validateEdit(m.Field, &m.Value); err != nil {
			return err
		}
	}
	for field, value := range m.Values {
		legacy := value.Type == legacyVector
		if err := t.validateEdit(field, &value); err != nil {
			return err
		}
		if legacy {
			m.Values[field] = value
		}
	}
	return nil
}

func (t *Table) validateEdit(id string, value *cell) error {
	if value.Type == legacyVector {
		field := t.fields[id]
		if !field.legacy || value.Number != 0 || value.Integer != 0 {
			return ErrInvalidSegment
		}
		decoded, ok := binaryJSON(value.Text, field)
		if !ok {
			return ErrInvalidSegment
		}
		*value = decoded
	}
	return t.validateValue(id, *value)
}

func (t *Table) validateValue(id string, value cell) error {
	field, ok := t.fields[id]
	if !ok || value.Type != field.kind || !field.accepts(value) {
		return ErrInvalidSegment
	}
	switch value.Type {
	case dictionaryText:
		if !field.validIndex(value.Number) || value.Text != "" || value.Integer != 0 {
			return ErrInvalidSegment
		}
	case TypeText, TypeBlob, TypeJSON, TypeVector8, TypeVector16, TypeVector32:
		if value.Type == TypeJSON {
			normalized, ok := jsonCell(value.Text)
			if !ok || normalized.Text != value.Text {
				return ErrInvalidSegment
			}
		}
		if field.size > 0 && !field.validBinary(value.Text) {
			return ErrInvalidSegment
		}
		switch {
		case value.Number != 0 || value.Integer != 0:
			return ErrInvalidSegment
		case t.store != nil && t.store.options.MaxValueBytes > 0 && len(value.Text) > t.store.options.MaxValueBytes:
			return ErrInvalidSegment
		}
	case TypeReal:
		if math.IsNaN(value.Number) || math.IsInf(value.Number, 0) || value.Text != "" || value.Integer != 0 {
			return ErrInvalidSegment
		}
	case TypeDateTime, TypeInteger, TypeBoolean:
		if value.Type == TypeBoolean && (value.Integer < 0 || value.Integer > 1) {
			return ErrInvalidSegment
		}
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
	schema, defs, err := t.store.readSchema(ctx, t.id)
	switch {
	case err != nil:
		return err
	case !maps.Equal(schema, t.schema) || defs.hash(schema) != t.hash:
		return ErrInvalidSchema
	}
	return nil
}

func (s *Store) readSchema(ctx context.Context, id string) (Schema, fields, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	data, err := s.storage.Read(ctx, s.key(id, "schema.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil, ErrNotFound
	case err != nil:
		return nil, nil, fmt.Errorf("table: read schema: %w", err)
	}
	return decodeSchemaObject(data)
}

func decodeSchemaObject(data []byte) (Schema, fields, error) {
	if len(data) > 5 && data[5] == legacySchema {
		var old map[string]Type
		if err := codec.Unpack(legacySchema, data, &old); err != nil {
			return nil, nil, err
		}
		schema := make(Schema, len(old))
		for id, k := range old {
			switch k {
			case TypeText:
				schema[id] = "TEXT"
			case TypeReal:
				schema[id] = "REAL"
			case TypeDateTime:
				schema[id] = "DATETIME"
			default:
				return nil, nil, fmt.Errorf("%w: legacy field %q requires migration", ErrInvalidSchema, id)
			}
		}
		return schema.compile()
	}
	var schema Schema
	if err := codec.Unpack(objectSchema, data, &schema); err != nil {
		return nil, nil, fmt.Errorf("table: decode schema: %w", err)
	}
	// Only persisted schemas can use the original spelling. Keep its hash
	// for WAL/segment replay while exposing VECTOR32 to callers.
	var legacy []string
	enums := make(map[string]string)
	for id, decl := range schema {
		switch decl {
		case "NUMBER":
			schema[id] = "REAL"
		case "DATE":
			schema[id] = "DATETIME"
		}
		if args, ok := strings.CutPrefix(decl, "ENUM("); ok {
			schema[id] = "TEXT IN (" + args
			enums[id] = decl
		}
		if args, ok := strings.CutPrefix(decl, "VECTOR("); ok {
			legacy = append(legacy, id)
			schema[id] = "VECTOR32(" + args
		}
	}
	canonical, defs, err := schema.compile()
	if err != nil {
		return nil, nil, err
	}
	for id, decl := range enums {
		d := defs[id]
		if d.kind != dictionaryText {
			return nil, nil, ErrInvalidSchema
		}
		d.legacyEnum = decl
		defs[id] = d
	}
	for _, id := range legacy {
		d := defs[id]
		d.legacy = true
		defs[id] = d
	}
	return canonical, defs, nil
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
