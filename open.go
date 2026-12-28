package table

import (
	"context"
	"maps"

	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
)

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
	if defs.upgrade != "" {
		if err := t.migrateSchema(ctx, defs.upgrade); err != nil {
			return nil, t.discard(err)
		}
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
