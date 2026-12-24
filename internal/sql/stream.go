package sql

import (
	"context"
	"database/sql/driver"
	"io"
	"math"

	"github.com/kelindar/table"
)

// Pull exactly one projected row at a time. Never suspend Table.Each
// across a driver call, since that would hold a read lock on the table.
func (b *binder) stream(ctx context.Context, t *table.Table, out Result, fields []expression, match predicate, limit, offset int, p *projection) (Result, error) {
	var wide *widePlan
	if p != nil {
		wide = p.wide
	} else {
		wide = planWide(fields)
	}
	size := 0
	if match == nil {
		size = offset + min(limit, math.MaxInt-offset)
	}
	if size > 0 && size <= 64 {
		next, err := t.Snapshot(ctx, size)
		if err != nil {
			return Result{}, err
		}
		return streamRows(ctx, next, out, fields, match, limit, offset, b.evalErr, b.meter, wide), nil
	}
	next, closeView, err := t.Cursor(ctx)
	out.Release = closeView
	if err != nil {
		return Result{}, err
	}
	return streamRows(ctx, next, out, fields, match, limit, offset, b.evalErr, b.meter, wide), nil
}

func streamRows(ctx context.Context, next func() (table.Row, bool), out Result, fields []expression, match predicate, limit, offset int, failure *error, m *meter, wide *widePlan) Result {
	var reader table.RowReader
	var values []any
	if wide != nil {
		values = make([]any, len(fields))
	}
	out.Next = func(dest []driver.Value) error {
		for limit > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, ok := next()
			if !ok {
				break
			}
			if m != nil {
				if err := m.scan(); err != nil {
					return err
				}
			}
			reader.Reset(row)
			keep := match == nil || match(&reader)
			if failure != nil && *failure != nil {
				return *failure
			}
			if !keep {
				continue
			}
			if m != nil {
				m.matched++
			}
			if offset > 0 {
				offset--
				continue
			}
			if wide != nil {
				reader.Project(wide.columns, values)
				if wide.id >= 0 {
					values[wide.id] = reader.ID()
				}
				for i, v := range values {
					dest[i] = v
				}
			} else {
				for i, f := range fields {
					dest[i] = f.value(&reader)
				}
			}
			if failure != nil && *failure != nil {
				return *failure
			}
			limit--
			if m != nil {
				return measure(m, dest)
			}
			return nil
		}
		return io.EOF
	}
	return out
}

// Short projections use the individual SIMD field readers. Wide projections
// with distinct column names can dispatch all cells in one pass.
type widePlan struct {
	columns map[string]int
	id      int
}

func planWide(fields []expression) *widePlan {
	if len(fields) < 8 {
		return nil
	}
	p := &widePlan{columns: make(map[string]int, len(fields)), id: -1}
	for i, f := range fields {
		if f.name == "_id" {
			if p.id >= 0 {
				return nil
			}
			p.id = i
			continue
		}
		if _, dup := p.columns[f.name]; dup || f.name == "" || f.name == "cosine_distance" || f.kind == "json" {
			return nil
		}
		p.columns[f.name] = i
	}
	return p
}
