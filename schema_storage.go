package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
)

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
	fields  fields
	hash    uint64
	upgrade string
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
	data, etag, err := s.storage.ReadVersion(ctx, s.key(id, "schema.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, layout{}, ErrNotFound
	case err != nil:
		return nil, layout{}, fmt.Errorf("table: read schema: %w", err)
	}
	if len(data) > 5 && data[5] == schemaTag {
		var disk diskSchema
		if err := codec.Unpack(schemaTag, data, &disk); err != nil {
			return nil, layout{}, err
		}
		schema, defs, err := disk.Columns.compile()
		return schema, layout{fields: defs, hash: disk.Hash}, err
	}
	schema, defs, err := column.Decode(data)
	return schema, layout{fields: defs, hash: column.Hash(schema, defs), upgrade: etag}, err
}

// If another creator wins, use the persisted schema for validation.
func (s *Store) openSchema(ctx context.Context, id string, schema Schema, defs fields) (Schema, layout, error) {
	stored, compiled, err := s.readSchema(ctx, id)
	if schema == nil || !errors.Is(err, ErrNotFound) {
		return stored, compiled, err
	}
	hash := defs.hash(schema)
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
