package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
)

// Schema maps field IDs to TEXT, REAL, INTEGER, BOOLEAN, DATETIME, BLOB,
// JSON, VECTOR4(n), VECTOR8(n), VECTOR16(n) or VECTOR32(n).
// Type names ignore case. Use a column CHECK or shorthand such as
// "TEXT IN ('a','b')" and "INTEGER >= 0". Missing fields are allowed.
// Double a single quote inside a label to escape it.
type Schema map[string]string

// Type identifies the type accepted by a field.
type Type uint8

const (
	// TypeText accepts text values.
	TypeText = Type(column.Text)
	// TypeReal accepts numeric values.
	TypeReal = Type(column.Real)
	// TypeDateTime accepts time.Time values.
	TypeDateTime = Type(column.DateTime)
	// TypeInteger stores signed 64-bit integers.
	TypeInteger = Type(column.Integer)
	// TypeBoolean stores true and false.
	TypeBoolean = Type(column.Boolean)
	// TypeJSON stores a single JSON value.
	TypeJSON = Type(column.JSON)

	// TypeVector8 stores GGML Q8_0 blocks.
	TypeVector8 = Type(column.Vector8)
	// TypeVector16 stores IEEE binary16 components.
	TypeVector16 = Type(column.Vector16)
	// TypeVector32 preserves finite IEEE binary32 components.
	TypeVector32 = Type(column.Vector32)
	// TypeVector4 stores GGML Q4_0 blocks.
	TypeVector4 = Type(column.Vector4)
	// TypeBlob stores variable-length byte strings.
	TypeBlob = Type(column.Blob)
)

type cell = column.Cell
type definition = column.Definition
type fields map[string]definition

func (s Schema) compile() (Schema, fields, error) {
	return column.Compile(s)
}

func schemaHash(s Schema) uint64 {
	return column.Hash(s)
}

func (t *Table) maxValueBytes() int {
	if t.store == nil {
		return 0
	}
	return t.store.options.MaxValueBytes
}

// The storage identity stays fixed even if declarations are normalized.
// Segments, checkpoints and the WAL all refer to this hash.
const schemaTag = 20

type diskSchema struct {
	Columns Schema
	Hash    uint64
}

type layout struct {
	fields fields
	hash   uint64
}

func (t *Table) loadSchema(ctx context.Context) error {
	schema, defs, err := t.store.readSchema(ctx, t.id)
	switch {
	case err != nil:
		return err
	case !maps.Equal(schema, t.schema) || defs.hash != t.hash:
		return ErrInvalidSchema
	}
	return nil
}

func (s *Store) readSchema(ctx context.Context, id string) (Schema, layout, error) {
	if err := ctx.Err(); err != nil {
		return nil, layout{}, err
	}
	data, _, err := s.storage.ReadVersion(ctx, s.key(id, "schema.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, layout{}, ErrNotFound
	case err != nil:
		return nil, layout{}, fmt.Errorf("table: read schema: %w", err)
	}
	return decodeSchemaObject(data)
}

func decodeSchemaObject(data []byte) (Schema, layout, error) {
	var disk diskSchema
	if err := codec.Unpack(schemaTag, data, &disk); err != nil {
		return nil, layout{}, codec.StorageError(data, err, 1, 6, 17)
	}
	schema, defs, err := disk.Columns.compile()
	return schema, layout{fields: defs, hash: disk.Hash}, err
}

// If another creator wins, use the persisted schema for validation.
func (s *Store) openSchema(ctx context.Context, id string, schema Schema, defs fields) (Schema, layout, error) {
	stored, compiled, err := s.readSchema(ctx, id)
	if schema == nil || !errors.Is(err, ErrNotFound) {
		return stored, compiled, err
	}
	hash := schemaHash(schema)
	data, err := codec.Pack(schemaTag, diskSchema{schema, hash})
	switch {
	case err != nil:
		return nil, layout{}, fmt.Errorf("table: encode schema: %w", err)
	case int64(len(data)) > s.options.MaxObjectBytes:
		return nil, layout{}, ErrTooLarge
	}
	_, created, err := s.storage.Create(ctx, s.key(id, "schema.bin"), data)
	switch {
	case err != nil:
		return nil, layout{}, fmt.Errorf("table: create schema: %w", err)
	case created:
		return schema, layout{fields: defs, hash: hash}, nil
	default:
		return s.readSchema(ctx, id)
	}
}

// Tables returns an owned, sorted list of table IDs under this store's prefix,
// including tables created by other stores. Discovery does not load rows.
func (s *Store) Tables(ctx context.Context) ([]string, error) {
	return s.discover(ctx, nil)
}

// Schemas lists owned table definitions without loading table rows.
func (s *Store) Schemas(ctx context.Context) (map[string]Schema, error) {
	schemas := make(map[string]Schema)
	if _, err := s.discover(ctx, schemas); err != nil {
		return nil, err
	}
	return schemas, nil
}

func (s *Store) discover(ctx context.Context, schemas map[string]Schema) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	entries, err := s.storage.List(ctx, s.key("", ""))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list tables: %w", err)
	}
	var ids []string
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !identity.Valid(id) {
			continue
		}
		schema, _, err := s.readSchema(ctx, id)
		if IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if schemas != nil {
			schemas[id] = schema
		} else {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// Open opens a table with an immutable schema. A nil schema only opens an
// existing table and returns ErrNotFound if absent. A non-nil schema creates
// the table if absent, or returns ErrInvalidSchema if its field IDs or types
// differ from the existing schema. An empty non-nil schema is invalid.
// Concurrent creation uses the persisted schema without replacing it.
// A later load failure can leave the table created; retry Open to load it.
// Open borrows schema for this call and keeps a copy when creating. Do not
// mutate schema until the call returns; later changes do not affect the table.
func (s *Store) Open(ctx context.Context, id string, schema Schema) (opened *Table, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	var requested fields
	if schema != nil {
		schema, requested, err = schema.compile()
		if err != nil {
			return nil, err
		}
	}
	existing, shared, err := s.beginOpen(ctx, id)
	switch {
	case err != nil:
		return nil, err
	case shared && schema != nil && !maps.Equal(schema, existing.schema):
		return nil, ErrInvalidSchema
	case shared:
		return existing, nil
	}
	defer func() { s.finishOpen(id, opened) }()
	return s.loadTable(ctx, id, existing, schema, requested)
}

// Revalidate the persisted schema even for a cached handle. Only a new
// table needs a full load, including the local WAL and remote segments.
func (s *Store) loadTable(ctx context.Context, id string, existing *Table, schema Schema, requested fields) (*Table, error) {
	stored, defs, err := s.openSchema(ctx, id, schema, requested)
	switch {
	case err != nil:
		return nil, err
	case schema != nil && !maps.Equal(stored, schema):
		return nil, ErrInvalidSchema
	case existing != nil && (!maps.Equal(stored, existing.schema) || defs.hash != existing.hash):
		return nil, ErrInvalidSchema
	case existing != nil:
		return existing, nil
	}

	config := Table{fields: defs.fields, store: s, id: id, hash: defs.hash, schema: stored, maxRowBytes: column.RowSizeLimit(stored, s.options.MaxValueBytes)}
	t, err := config.load(ctx)
	if err != nil {
		return nil, err
	}
	t.start()
	return t, nil
}

// A waiter shares a successful load, never the initiating caller's failure
// or cancellation. Only contended opens need a notification channel.
type openWait struct {
	done  chan struct{}
	table *Table
}

func (s *Store) beginOpen(ctx context.Context, id string) (existing *Table, shared bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
		if s.state.Load() != storeOpen {
			s.mu.Unlock()
			return nil, false, ErrClosed
		}
		if _, busy := s.opening[id]; !busy {
			s.opening[id] = nil
			existing = s.tables[id]
			s.mu.Unlock()
			return existing, false, nil
		}
		opening := s.openWait(id)
		s.mu.Unlock()
		if err := wait.For(ctx, opening.done); err != nil {
			return nil, false, err
		}
		if opening.table != nil {
			return opening.table, true, nil
		}
	}
}

// Called with mu held for an ID that is currently loading.
func (s *Store) openWait(id string) *openWait {
	if s.opening[id] == nil {
		s.opening[id] = &openWait{done: make(chan struct{})}
	}
	return s.opening[id]
}

func (s *Store) finishOpen(id string, t *Table) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t != nil && s.tables[id] == nil {
		s.tables[id] = t
		s.opened = append(s.opened, t)
		if s.maintenance == nil {
			s.maintenance = make(chan struct{})
			go s.maintain()
		}
	}
	if opening := s.opening[id]; opening != nil {
		opening.table = t
		close(opening.done)
	}
	delete(s.opening, id)
}

func validateID(id string) error {
	if !identity.Valid(id) {
		return ErrInvalidID
	}
	return nil
}
