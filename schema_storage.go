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

// If another creator wins, use the persisted schema for validation.
func (s *Store) openSchema(ctx context.Context, id string, schema Schema, defs fields) (Schema, fields, error) {
	stored, compiled, err := s.readSchema(ctx, id)
	if schema == nil || !errors.Is(err, ErrNotFound) {
		return stored, compiled, err
	}
	data, err := codec.Pack(objectSchema, schema)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("table: encode schema: %w", err)
	case int64(len(data)) > s.options.MaxObjectBytes:
		return nil, nil, ErrTooLarge
	}
	_, created, err := s.storage.Create(ctx, s.key(id, "schema.bin"), data)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("table: create schema: %w", err)
	case created:
		return schema, defs, nil
	default:
		return s.readSchema(ctx, id)
	}
}
