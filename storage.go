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
	"unicode/utf8"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"golang.org/x/sync/errgroup"
)

type segmentState struct {
	generation uint64
	covered    bool
}

type objectStore interface {
	Read(context.Context, string) ([]byte, error)
	ReadVersion(context.Context, string) ([]byte, string, error)
	List(context.Context, string) ([]fs.DirEntry, error)
	Write(context.Context, string, []byte) error
	Create(context.Context, string, []byte) (string, bool, error)
	Replace(context.Context, string, string, []byte) (string, bool, error)
	Delete(context.Context, string) error
}

func (t *Table) list(ctx context.Context, dir string) ([]fs.DirEntry, error) {
	entries, err := t.store.storage.List(ctx, t.key(dir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list %s: %w", dir, err)
	}
	return entries, nil
}

// Refresh pulls changes from S3 into this table without waiting for uploads.
// Active tables normally poll every five seconds. Call Refresh to read
// another writer's changes sooner after its upload succeeds.
// If a read fails or the context expires, already merged changes remain
// visible. Retrying resumes the merge. [Table.Stats] reports the outcome.
func (t *Table) Refresh(ctx context.Context) error {
	if t.historical {
		return ErrReadOnly
	}
	return t.runActive(ctx, func(ctx context.Context) error {
		err := t.refresh(ctx)
		t.recordRefresh(err)
		return err
	})
}

func (t *Table) refresh(ctx context.Context) error {
scan:
	for {
		// A concurrent upload may be absent from the listing. Stamp it
		// with this generation so it survives the sweep below.
		t.mu.Lock()
		t.generation++
		t.mu.Unlock()

		// List before reading the pointer: a segment already pruned from this
		// listing must be represented by the snapshot we are about to read.
		entries, err := t.list(ctx, "segments")
		if err != nil {
			return err
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return err
		}
		t.observeHistory(root.Last != 0, root.pendingRelease())
		if root.Coverage != t.covered.Head {
			t.covered = snapshot{}
		}
		head := root.Head
		changed := head.ID != "" && head.ID != t.checkpoint
		if changed {
			t.prefix = snapshot{}
			t.pollDelay = 0
			retry, err := t.retryCheckpoint(ctx, etag, t.refreshCheckpoint(ctx, root))
			if retry {
				continue
			}
			if err != nil {
				return err
			}
		}
		for _, name := range t.unseen(entries) {
			if err := ctx.Err(); err != nil {
				return err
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
				return t.mergeSegment(name, seg)
			}); err != nil {
				return err
			}
		}
		t.mu.Lock()
		t.held = 0
		for name, state := range t.known {
			switch {
			case state.generation != t.generation:
				delete(t.known, name)
			case state.covered && t.versioned:
				t.held++
			}
		}
		t.mu.Unlock()
		return ctx.Err()
	}
}

func (t *Table) mergeSegment(name string, seg segment) error {
	for _, m := range seg.Mutations {
		if err := t.apply(m); err != nil {
			return fmt.Errorf("table: apply segment %q: %w", name, err)
		}
		t.observe(m.Stamp)
	}
	t.known[name] = segmentState{generation: t.generation}
	return nil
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

func (t *Table) refreshCheckpoint(ctx context.Context, root tableRoot) error {
	m, err := t.readCurrent(ctx, root, cacheRows)
	if err != nil {
		return err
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
	t.checkpoint, t.shards = root.Head.ID, m.Shards
	return nil
}

// Coverage includes every segment added to the parent. A skipped generation
// or a forgotten segment after pruning requires the normal shard merge.
func (t *Table) coversCheckpoint(m checkpoint.Manifest) bool {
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

func (t *Table) mergeShards(ctx context.Context, m checkpoint.Manifest) error {
	changed := checkpoint.Changed(t.shards, m.Shards)
	switch len(changed) {
	case 0:
		return nil
	case 1:
		return t.mergeShard(ctx, m, changed[0])
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(maxShardReads)
	for _, i := range changed {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error { return t.mergeShard(ctx, m, i) })
	}
	return group.Wait()
}

func (t *Table) mergeShard(ctx context.Context, m checkpoint.Manifest, i int) (err error) {
	defer recoverStorage(&err)
	if err := ctx.Err(); err != nil {
		return err
	}
	records, err := t.readShard(ctx, m, i, cacheRows)
	if err != nil {
		return err
	}
	return t.call(ctx, func() error {
		return t.mergeCheckpoint(diskCheckpoint{Records: records, MaxClock: m.Meta.MaxClock})
	})
}

// Storage workers cannot propagate panics back to the calling goroutine.
func recoverStorage(err *error) {
	if v := recover(); v != nil {
		*err = fmt.Errorf("storage panic: %v", v)
	}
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

// Mark known segments together, then release the lock before any reads.
// Unseen segments are recorded only after their mutations have been applied.
func (t *Table) unseen(entries []fs.DirEntry) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".bin") {
			continue
		}
		if state, ok := t.known[name]; ok {
			state.generation = t.generation
			t.known[name] = state
		} else {
			names = append(names, name)
		}
	}
	return names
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
		legacy := value.Type == column.LegacyVector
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
	if value.Type == column.LegacyVector {
		field := t.fields[id]
		if field.Kind != column.Vector32 || field.Stored == "" || value.Number != 0 || value.Integer != 0 {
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
	if !ok || value.Type != field.Kind || !field.Accepts(value) {
		return ErrInvalidSegment
	}
	switch value.Type {
	case column.Dictionary:
		if !field.ValidIndex(value.Number) || value.Text != "" || value.Integer != 0 {
			return ErrInvalidSegment
		}
	case column.Text, column.Blob, column.JSON, column.Vector8, column.Vector16, column.Vector32:
		if value.Type == column.Text && !utf8.ValidString(value.Text) {
			return ErrInvalidSegment
		}
		if value.Type == column.JSON {
			normalized, ok := codec.NormalizeJSON(value.Text)
			if !ok || normalized != value.Text {
				return ErrInvalidSegment
			}
		}
		if field.Size > 0 && !field.Kind.VectorWidth().Valid(value.Text, field.Dims) {
			return ErrInvalidSegment
		}
		switch {
		case value.Number != 0 || value.Integer != 0:
			return ErrInvalidSegment
		case t.store != nil && t.store.options.MaxValueBytes > 0 && len(value.Text) > t.store.options.MaxValueBytes:
			return ErrInvalidSegment
		}
	case column.Real:
		if math.IsNaN(value.Number) || math.IsInf(value.Number, 0) || value.Text != "" || value.Integer != 0 {
			return ErrInvalidSegment
		}
	case column.DateTime, column.Integer, column.Boolean:
		if value.Type == column.Boolean && (value.Integer < 0 || value.Integer > 1) {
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

func (t *Table) prepare(items []queued, size int64) (*batch, error) {
	newID := identity.New
	if t.store.newSegmentID != nil {
		newID = t.store.newSegmentID
	}
	id, err := newID()
	if err != nil {
		return nil, err
	}
	seg := segmentOf[queued]{ID: id, SchemaHash: t.hash, Mutations: items}
	var data []byte
	if encode := t.store.encodeSegment; encode != nil {
		data, err = encode(seg)
	} else {
		data, err = codec.PackSized(objectSegment, seg, int(size)+batchOverhead)
	}
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) > t.batchLimit():
		return nil, ErrTooLarge
	}
	return &batch{key: path.Join(t.key("segments"), id+".bin"), data: data, items: items, size: size}, nil
}

// Publish the new batches together. On failure, the original queue stays
// intact for retry and no prefix is uploaded twice.
func (t *Table) prepareBatches() error {
	batches := t.batches
	limit := t.batchLimit() - batchOverhead
	maxItems := len(t.queue)
	for items := t.queue; len(items) > 0; {
		end, size := 1, items[0].size
		for end < min(len(items), maxItems) && size+items[end].size <= limit {
			size += items[end].size
			end++
		}
		b, err := t.prepare(items[:end:end], size)
		if err != nil {
			// A segment can exceed the estimate. Retry with smaller groups.
			if end > 1 && errors.Is(err, ErrTooLarge) {
				maxItems = end / 2
				continue
			}
			clear(t.batches[len(t.batches):cap(t.batches)])
			return err
		}
		b.index = len(batches)
		batches = append(batches, b)
		items = items[end:]
	}
	t.batches = batches
	t.queue = nil
	t.queueBytes = 0
	return nil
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
	return column.Decode(data)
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
