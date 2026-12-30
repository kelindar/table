package sql

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Prepare configures reusable readers and execution state before publication.
func (s *Statement) Prepare() {
	// Resolved predicates and composed queries use fresh nodes on every run.
	if s.Node == nil || s.Predicate != nil || s.Catalog || s.Complex {
		return
	}
	s.pool = &sync.Pool{New: newExecution}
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
	// Count consecutive sets matched, once per ID per set. Only the first
	// set can add candidates, even when later IN lists are much larger.
	seen := make(map[string]int, len(p.IDs))
	ids = slices.Grow(ids, len(p.IDs))
	for i, set := 0, p.IDs; ; i++ {
		for _, x := range set {
			id, err := b.bindID(x)
			if err != nil {
				return nil, err
			}
			if id == "" || seen[id] != i {
				continue
			}
			if i == 0 {
				ids = append(ids, id)
			}
			seen[id] = i + 1
		}
		if i == len(p.Intersect) {
			break
		}
		set = p.Intersect[i]
	}
	if len(p.Intersect) > 0 {
		ids = slices.DeleteFunc(ids, func(id string) bool { return seen[id] <= len(p.Intersect) })
	}
	return ids, nil
}

func (b *binder) bindID(x ast.Expr) (string, error) {
	if lit, ok := x.(*ast.StringLit); ok {
		return lit.Value, nil
	}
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

// A pool entry is exclusive to one execution, through Rows.Close for a
// stream. Bound readers and runner scratch are not safe to share.
type execution struct {
	schema     table.Schema
	stream     rowStream
	release    func()
	recycle    func()
	binding    binder
	reader     table.RowReader
	projection projection
	entries    map[ast.Expr]cachedExpr
	text       []*parameter
}

// Reuse one reader across buffered stages. Streams retain it until Close.
func (b *binder) initReader() {
	if b.reader == nil {
		b.reader = new(table.RowReader)
	}
}

func (e *execution) reset() {
	if e.release != nil {
		e.release()
		e.release = nil
	}
	// An unlimited scan that returned many matches is a poor candidate
	// for building an index. Reconsider after each execution.
	e.projection.broad = e.projection.stream && e.projection.limit-e.stream.limit > 256
	e.stream.reset()
	e.binding = binder{}
	e.reader.Reset(table.Row{})
	if e.projection.groups != nil {
		e.projection.groups.Reset()
	}
	for _, slot := range e.text {
		slot.value = ""
	}
	clear(e.text)
	e.text = e.text[:0]
}

func newExecution() any { return &execution{entries: make(map[ast.Expr]cachedExpr)} }

type parameter struct {
	value   any
	dynamic bool
}

// Specialized patterns and inexact integers retain their original literal.
func (s *parameter) input() (expr.Input, error) {
	if s.dynamic {
		switch v := s.value.(type) {
		case string:
			return expr.Input{Kind: kindText, Read: s.read, Text: parameterReader[string](s)}, nil
		case float64:
			return expr.Input{Kind: kindNumber, Real: parameterReader[float64](s)}, nil
		case bool:
			return expr.Input{Kind: kindBool, Read: s.read}, nil
		case int64:
			if codec.ExactReal(v) {
				return expr.Input{Kind: kindInteger, Integer: parameterReader[int64](s)}, nil
			}
		}
		s.dynamic = false
	}
	return expr.Constant(s.value)
}

func (s *parameter) read() any { return s.value }
func parameterReader[T string | int64 | float64](slot *parameter) func() (T, bool) {
	return func() (T, bool) {
		v, ok := slot.value.(T)
		return v, ok
	}
}

type cachedExpr struct {
	dynamic, disabled bool
	field             record.Expression
	args              []*parameter
}

// bind returns nil for values that cannot be retained in a reusable plan.
func (c *cachedExpr) bind(e *execution, v any) *parameter {
	if c.disabled {
		return nil
	}
	switch value := v.(type) {
	case string:
		// Bound the strings retained by a specialized pattern.
		if !c.dynamic {
			if len(value) > 4096 || len(c.args) >= 8 {
				c.disabled = true
				return nil
			}
			v = strings.Clone(value)
		}
	case int64, float64, bool, nil:
	default:
		c.disabled = true
		return nil
	}
	slot := &parameter{value: v, dynamic: c.dynamic}
	c.args = append(c.args, slot)
	if _, text := v.(string); text && c.dynamic {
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
			if !codec.ExactReal(value) {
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
	// Bound plans span connections and stores. A matching table name
	// alone does not guarantee compatible field readers or SELECT *.
	// Compare map identity first so repeated queries on one pool stay O(1).
	if reflect.ValueOf(state.schema) != reflect.ValueOf(b.schema) {
		if !maps.Equal(state.schema, b.schema) {
			clear(state.entries)
			state.projection = projection{}
		}
		state.schema = b.schema
	}
	b.execution, b.reader = state, &state.reader
	// Keep the binder passed through aggregate.Binder in reusable storage.
	state.binding = b
	out, err := s.dispatch(ctx, &state.binding, t)
	if out.Next == nil || err != nil {
		// Drop group state immediately, even for a small LIMIT over many
		// groups. Only the output slots stay live through Rows.Close.
		state.reset()
		if err != nil || state.projection.groups == nil || b.meter != nil || len(out.Values) == 0 || cap(out.Values) > 4096 {
			s.pool.Put(state)
			return out, err
		}
		state.projection.out.Values = out.Values
		out.Cursor = &state.stream.driverRows
	}
	state.release = out.Release
	if state.recycle == nil {
		pool := s.pool
		state.recycle = func() {
			if values := state.projection.out.Values; values != nil {
				clear(values)
				state.projection.out.Values = values[:0]
			} else {
				state.reset()
			}
			pool.Put(state)
		}
	}
	out.Release = state.recycle
	return out, err
}
