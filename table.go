package table

import (
	"context"
	"maps"
)

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.schema) }

// Read returns an owned copy of a visible row from the local view. It returns
// ErrNotFound and a zero row when the row is missing or deleted. Use IsNotFound
// to distinguish absence from cancellation and other read failures.
// After Store.Close starts, loaded tables remain readable; sleeping tables
// return ErrClosed because they cannot reload.
func (t *Table) Read(ctx context.Context, id string) (Row, error) {
	if err := ctx.Err(); err != nil {
		return Row{}, err
	}
	if err := validateID(id); err != nil {
		return Row{}, err
	}
	for {
		t.mu.RLock()
		if t.records == nil {
			t.mu.RUnlock()
			if err := t.ensureActive(ctx); err != nil {
				return Row{}, err
			}
			continue
		}
		t.touch()
		r, ok := t.records[id]
		if !ok || !r.Exists {
			t.mu.RUnlock()
			return Row{}, ErrNotFound
		}
		result := Row{id: id, payload: r.Payload, schema: t.schema, maxValueBytes: t.store.options.MaxValueBytes, maxRowBytes: t.maxRowBytes}
		t.mu.RUnlock()
		return result, nil
	}
}
