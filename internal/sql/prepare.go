package sql

import (
	"context"
	"fmt"
	"iter"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A prepared statement can share schema-bound column readers. Anything
// containing parameters or runner scratch space stays local to the execution.
type projection struct {
	once    sync.Once
	wide    *widePlan
	fields  []record.Expression
	columns []string
	kinds   []string
	err     error
}

// Prepare configures reusable readers and execution state before publication.
func (s *Statement) Prepare() {
	switch n := s.Node.(type) {
	case *ast.SelectStatement:
		if s.Catalog || s.Complex {
			return
		}
		s.prepareProjection(n)
	case *ast.UpdateStatement, *ast.DeleteStatement, *ast.InsertStatement:
	default:
		return
	}
	s.pool = &sync.Pool{New: newExecution}
}

// Only direct columns and stars can share readers across executions.
func (s *Statement) prepareProjection(n *ast.SelectStatement) {
	if s.Grouped || n.Distinct.IsValid() {
		return
	}
	for _, col := range n.Columns {
		if _, ok := col.Expr.(*ast.Ident); !ok && !col.Star.IsValid() {
			return
		}
	}
	s.projection = &projection{}
}

func (p *projection) bind(ctx context.Context, b *binder, n *ast.SelectStatement, out *Result) ([]record.Expression, error) {
	if p == nil {
		return b.Project(ctx, n.Columns, out)
	}
	p.once.Do(func() {
		var result Result
		p.fields, p.err = b.Project(ctx, n.Columns, &result)
		p.columns = result.Columns
		p.kinds = result.Kinds
		p.wide = planWide(p.fields)
	})
	out.Columns = p.columns
	out.Kinds = p.kinds
	return p.fields, p.err
}

// Bind each set in parameter order even when a previous intersection was empty.
// Preserve the first set's order, which also determines the order of writes.
func (b *binder) bindIDs(p plan.Access, ids []string) ([]string, error) {
	if len(p.IDs) == 1 && len(p.Intersect) == 0 {
		id, err := b.bindID(p.IDs[0])
		if id == "" {
			return ids, err
		}
		return append(ids, id), nil
	}
	seen := make(map[string]bool, len(p.IDs))
	seen[""] = true // NULL and empty IDs never match.
	for _, x := range p.IDs {
		id, err := b.bindID(x)
		if err != nil {
			return nil, err
		}
		if !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	for _, set := range p.Intersect {
		clear(seen)
		for _, x := range set {
			id, err := b.bindID(x)
			if err != nil {
				return nil, err
			}
			seen[id] = true
		}
		ids = slices.DeleteFunc(ids, func(id string) bool { return !seen[id] })
	}
	return ids, nil
}

func (b *binder) bindID(x ast.Expr) (string, error) {
	v, err := b.Value(x)
	if err != nil || v == nil {
		return "", err
	}
	id, ok := v.(string)
	if !ok {
		return "", table.ErrInvalidID
	}
	return id, nil
}

// A nil ID slice scans the table. A non-nil empty slice matches nothing.
// Keep the ID buffer separate from the predicate retained by a stream.
func (b *binder) bindAccess(ctx context.Context, p plan.Access, scratch *[1]string) ([]string, error) {
	b.match = nil
	var err error
	if p.Before != nil {
		b.match, err = b.Where(ctx, p.Before)
	}
	if err != nil || p.IDs == nil {
		return nil, err
	}
	if b.schema == nil {
		return nil, fmt.Errorf("_id requires a table")
	}
	ids, err := b.bindIDs(p, scratch[:0])
	if err != nil || p.After == nil {
		return ids, err
	}
	left := b.match
	b.match, err = b.Where(ctx, p.After)
	if right := b.match; left != nil && err == nil {
		b.match = func(r *table.RowReader) bool { return left(r) && right(r) }
	}
	return ids, err
}

// Every buffered SELECT iterates the same source. Without a FROM clause
// there is one synthetic row, even when no columns are read.
func rows(ctx context.Context, t *table.Table, c *catalog, ids []string) iter.Seq2[table.Row, error] {
	return func(yield func(table.Row, error) bool) {
		switch {
		case t == nil && c == nil:
			yield(table.Row{}, nil)
		case t == nil:
			c.visit(ctx, yield)
		case ids == nil:
			t.Each(ctx)(yield)
		default:
			for _, id := range ids {
				row, err := t.Read(ctx, id)
				if !table.IsNotFound(err) && !yield(row, err) {
					return
				}
			}
		}
	}
}

// A buffered SELECT and an unordered write scan the same way. Keep the
// reader positioned on the match so projection can reuse the decoded row.
func (b *binder) scan(reader *table.RowReader, source iter.Seq2[table.Row, error], visit func(table.Row) (bool, error)) error {
	for row, err := range source {
		if err != nil {
			return err
		}
		reader.Reset(row)
		keep, err := b.accept(reader)
		if err != nil {
			return err
		}
		if keep {
			if more, err := visit(row); !more || err != nil {
				return err
			}
		}
	}
	return nil
}

// A pool entry is exclusive to one execution, through Rows.Close for a
// stream. Bound readers and runner scratch are not safe to share.
type execution struct {
	binding binder
	reader  table.RowReader
	group   *aggregate.Plan
	rank    *ranking
	entries map[ast.Expr]cachedExpr
	text    []*parameter
}

// Reuse one reader across buffered stages. Streams retain it until Close.
func (b *binder) rowReader() *table.RowReader {
	if b.reader == nil {
		b.reader = new(table.RowReader)
	}
	return b.reader
}

// An ordered statement leases its buffers with the rest of the execution.
// Bind the fields again on each run, since they can refer to new parameters.
func (e *execution) ordering(width int) *ranking {
	if e != nil && e.rank != nil {
		return e.rank
	}
	r := &ranking{index: -1}
	if width > 1 {
		r.multi = &tupleOrder{fields: make(record.Order, width)}
	}
	if e != nil {
		e.rank = r
	}
	return r
}

func (e *execution) reset() {
	e.binding = binder{}
	e.reader = table.RowReader{}
	if e.group != nil {
		e.group.Reset()
	}
	for _, slot := range e.text {
		slot.value = ""
	}
	clear(e.text)
	e.text = e.text[:0]

	// Release input references and keep only small heaps between queries.
	r := e.rank
	switch {
	case r == nil:
		return
	case cap(r.hits) > 64 || r.multi != nil && cap(r.multi.keys) > 1024:
		e.rank = nil
		return
	}
	clear(r.hits)
	r.hits = r.hits[:0]
	r.first = record.SortField{}
	if m := r.multi; m != nil {
		clear(m.fields)
		clear(m.keys[:cap(m.keys)])
		m.keys = m.keys[:0]
	}
}

func newExecution() any { return &execution{entries: make(map[ast.Expr]cachedExpr)} }

type parameter struct {
	value   any
	dynamic bool
}

func parameterReader[T string | int64 | float64](slot *parameter) func() (T, bool) {
	return func() (T, bool) {
		v, ok := slot.value.(T)
		return v, ok
	}
}

type cachedExpr struct {
	retry bool
	field record.Expression
	args  []*parameter
}

// bind returns nil for values that cannot be retained in a reusable plan.
func (c *cachedExpr) bind(e *execution, v any, dynamic bool) *parameter {
	if c == nil {
		return nil
	}
	switch value := v.(type) {
	case string:
		// Bound the strings retained by a specialized pattern.
		if !dynamic {
			if len(value) > 4096 || len(c.args) >= 8 {
				return nil
			}
			v = strings.Clone(value)
		}
	case int64, float64, bool, nil:
	default:
		return nil
	}
	slot := &parameter{value: v, dynamic: dynamic}
	c.args = append(c.args, slot)
	if _, text := v.(string); text && dynamic {
		e.text = append(e.text, slot)
	}
	return slot
}

func (c cachedExpr) matches(b *binder) bool {
	if len(c.args) > len(b.args) {
		return false
	}
	for i, slot := range c.args {
		v := b.args[i].Value
		if !slot.dynamic {
			if slot.value != v {
				return false
			}
			continue
		}
		if reflect.TypeOf(slot.value) != reflect.TypeOf(v) {
			return false
		}
		switch value := v.(type) {
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return false
			}
		case int64:
			if int64(float64(value)) != value {
				return false
			}
		case string:
			b.execution.text = append(b.execution.text, slot)
		}
		slot.value = v
	}
	return true
}

func (s *Statement) execute(ctx context.Context, b binder, t *table.Table) (Result, error) {
	if s.pool == nil {
		local := b
		return s.dispatch(ctx, &local, t)
	}
	state := s.pool.Get().(*execution)
	b.execution, b.reader = state, &state.reader
	// Keep the binder passed through aggregate.Binder in reusable storage.
	state.binding = b
	out, err := s.dispatch(ctx, &state.binding, t)
	if out.Next == nil || err != nil {
		state.reset()
		s.pool.Put(state)
	} else {
		pool := s.pool
		release := out.Release
		out.Release = func() {
			if release != nil {
				release()
			}
			state.reset()
			pool.Put(state)
		}
	}
	return out, err
}
