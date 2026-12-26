package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"

	"github.com/kelindar/table/internal/identity"
)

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
