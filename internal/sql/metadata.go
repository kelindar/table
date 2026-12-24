package sql

import (
	"context"
	"maps"
	"slices"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
)

// One scan, with exact cardinality per column. Missing values are counted
// separately and do not enter the distinct sets.
func columnStats(ctx context.Context, e *Engine, name string) (Result, error) {
	t, err := e.Store.Open(ctx, name, nil)
	if err != nil {
		return Result{}, err
	}
	b := binder{schema: t.Schema()}
	names := slices.Sorted(maps.Keys(b.schema))
	type stats struct {
		field record.Expression
		nulls int64
		seen  map[record.Value]struct{}
	}
	cols := make([]stats, len(names))
	for i, n := range names {
		f, err := b.field(n)
		if err != nil {
			return Result{}, err
		}
		cols[i] = stats{field: f, seen: make(map[record.Value]struct{})}
	}
	m := limit.Meter{Options: e.Options}
	retained := 0
	var r table.RowReader
	for row, err := range t.Each(ctx) {
		if err != nil {
			return Result{}, err
		}
		if err = m.Scan(); err != nil {
			return Result{}, err
		}
		r.Reset(row)
		for i := range cols {
			c := &cols[i]
			v := record.ReadValue(c.field, &r)
			if !v.Valid {
				c.nulls++
				continue
			}
			if _, ok := c.seen[v]; ok {
				continue
			}
			retained++
			if err = m.Buffer(retained); err != nil {
				return Result{}, err
			}
			if err = m.Reserve(int64(48 + len(v.Text))); err != nil {
				return Result{}, err
			}
			c.seen[v] = struct{}{}
		}
	}
	out := Result{Columns: []string{"column_name", "data_type", "rows", "nulls", "distinct_values"}, Kinds: []string{"text", "text", "integer", "integer", "integer"}}
	for i, c := range cols {
		out.Values = append(out.Values, names[i], b.schema[names[i]], int64(m.Scanned), c.nulls, int64(len(c.seen)))
	}
	return out, nil
}
