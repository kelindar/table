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
		field     record.Expression
		nulls     int64
		low, high record.Value
		mean      float64
		seen      map[record.Value]struct{}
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
			if c.field.Kind != kindVector && c.field.Kind != kindJSON {
				dir := record.Direction{}
				if !c.low.Valid || dir.Compare(v, c.low) < 0 {
					c.low = v
				}
				if !c.high.Valid || dir.Compare(v, c.high) > 0 {
					c.high = v
				}
				x := v.Real
				if c.field.Kind == kindInteger {
					x = float64(v.Int)
				}
				c.mean += (x - c.mean) / float64(int64(m.Scanned)-c.nulls)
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
	out := Result{Columns: []string{"column_name", "data_type", "rows", "nulls", "distinct_values"}, Kinds: []string{kindText, kindText, kindInteger, kindInteger, kindInteger}}
	out.Columns = append(out.Columns, "min_value", "max_value", "avg_value")
	out.Kinds = append(out.Kinds, "scalar", "scalar", kindNumber)
	for i, c := range cols {
		var avg any
		if c.low.Valid && (c.field.Kind == kindNumber || c.field.Kind == kindInteger) {
			avg = c.mean
		}
		out.Values = append(out.Values, names[i], b.schema[names[i]], int64(m.Scanned), c.nulls, int64(len(c.seen)), c.low.Result(c.field.Kind), c.high.Result(c.field.Kind), avg)
	}
	return out, nil
}
