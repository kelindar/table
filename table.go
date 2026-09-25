package table

import (
	"context"
	"maps"
)

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.fields) }

// Read returns an owned copy of a visible row from the local view. It returns
// false without an error when the row is missing or deleted.
func (t *Table) Read(ctx context.Context, id string) (Row, bool, error) {
	if err := ctx.Err(); err != nil {
		return Row{}, false, err
	}
	if err := validateID(id); err != nil {
		return Row{}, false, err
	}
	t.mu.RLock()
	r, ok := t.records[id]
	if !ok || !r.Exists {
		t.mu.RUnlock()
		return Row{}, false, nil
	}
	result := copyRow(id, r, t.payloads[id], t.fields)
	result.maxValueBytes = t.options.MaxValueBytes
	result.maxObjectBytes = t.options.MaxObjectBytes
	t.mu.RUnlock()
	return result, true, nil
}
