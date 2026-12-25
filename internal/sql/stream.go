package sql

import (
	"context"
	"database/sql/driver"
	"io"

	"github.com/kelindar/table"
	budget "github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
)

// A stream owns its current row and reusable projection buffer. It
// never suspends Table.Each across driver calls, which would keep a
// table read lock while the client processes the previous result.
type rowStream struct {
	*binder
	fields        []record.Expression
	limit, offset int
	next          func() (table.Row, bool)
	reader        *table.RowReader
	wide          *widePlan
	values        []any
}

func (s *rowStream) open(ctx context.Context, t *table.Table, out Result, p *projection, size int) (Result, error) {
	if p != nil {
		s.wide = p.wide
	} else {
		s.wide = planWide(s.fields)
	}
	var err error
	if s.match == nil && size > 0 && size <= 64 {
		s.next, err = t.Snapshot(ctx, size)
	} else {
		s.next, out.Release, err = t.Cursor(ctx)
	}
	if err != nil {
		return Result{}, err
	}
	out.Next = s.rows(ctx)
	return out, nil
}

func (s *rowStream) rows(ctx context.Context) func([]driver.Value) error {
	if s.wide != nil {
		s.values = make([]any, len(s.fields))
	}
	return func(dest []driver.Value) error {
		if err := s.advance(ctx); err != nil {
			return err
		}
		return s.project(dest)
	}
}

func (s *rowStream) project(dest []driver.Value) error {
	if s.wide != nil {
		s.reader.Project(s.wide.columns, s.values)
		if s.wide.id >= 0 {
			s.values[s.wide.id] = s.reader.ID()
		}
		for i, v := range s.values {
			dest[i] = v
		}
	} else {
		for i, f := range s.fields {
			dest[i] = f.Value(s.reader)
		}
	}
	if err := s.evalErr; err != nil {
		return err
	}
	if s.meter != nil {
		return budget.Measure(s.meter, dest)
	}
	return nil
}

func (s *rowStream) advance(ctx context.Context) error {
	for s.limit > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, ok := s.next()
		if !ok {
			break
		}
		s.reader.Reset(row)
		matched, err := s.accept(s.reader)
		switch {
		case err != nil:
			return err
		case !matched:
			continue
		case s.offset > 0:
			s.offset--
		default:
			s.limit--
			return nil
		}
	}
	return io.EOF
}

// Short projections use the individual SIMD field readers. Wide projections
// with distinct column names can dispatch all cells in one pass.
type widePlan struct {
	columns map[string]int
	id      int
}

func planWide(fields []record.Expression) *widePlan {
	if len(fields) < 8 {
		return nil
	}
	p := &widePlan{columns: make(map[string]int, len(fields)), id: -1}
	for i, f := range fields {
		if f.Name == "_id" {
			if p.id >= 0 {
				return nil
			}
			p.id = i
			continue
		}
		if _, dup := p.columns[f.Name]; dup || f.Name == "" || f.Name == "cosine_distance" || f.Kind == "json" {
			return nil
		}
		p.columns[f.Name] = i
	}
	return p
}
