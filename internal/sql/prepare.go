package sql

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A prepared statement can share schema-bound column readers. Anything
// containing parameters or VM scratch space stays local to the execution.
type projection struct {
	once    sync.Once
	wide    *widePlan
	fields  []record.Expression
	columns []string
	kinds   []string
	err     error
}

func (s *Statement) Prepare() {
	n, ok := s.Node.(*ast.SelectStatement)
	if !ok {
		switch s.Node.(type) {
		case *ast.UpdateStatement, *ast.DeleteStatement, *ast.InsertStatement:
			s.pool = &sync.Pool{New: newExecution}
		}
		return
	}
	if s.Catalog || s.Complex {
		return
	}
	if s.Grouped {
		// Runners are leased per execution. Never freeze a clock, parameter or
		// embedding in a reusable aggregate plan.
		s.cacheGroup = true
		// WHERE and bounds are always rebound and never captured by the reducer.
		body := *n
		body.WhereExpr, body.LimitExpr, body.OffsetExpr = nil, nil, nil
		ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
			switch v := node.(type) {
			case *ast.BindExpr, *ast.TimestampLit:
				s.cacheGroup = false
			case *ast.StringLit:
				if strings.EqualFold(v.Value, "now") {
					s.cacheGroup = false
				}
			case *ast.Call:
				if expr.VectorFunction(v.Name.Name) {
					s.cacheGroup = false
				}
			}
			return node, nil
		}), &body)
	}
	if !s.Grouped && !n.Distinct.IsValid() && directProjection(n) {
		s.projection = &projection{}
	}
	// A direct lookup or plain projection has no VM state to lease.
	if (s.projection != nil || plan.CountAll(n)) && s.Access.Before == nil && s.Access.After == nil && len(n.OrderingTerms) == 0 {
		return
	}
	s.pool = &sync.Pool{New: newExecution}
}

func directProjection(n *ast.SelectStatement) bool {
	for _, col := range n.Columns {
		if _, ok := col.Expr.(*ast.Ident); !ok && !col.Star.IsValid() {
			return false
		}
	}
	return true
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

type scan struct {
	match  record.Predicate
	one    string
	ids    []string
	lookup bool
}

func (b *binder) bindAccess(ctx context.Context, p plan.Access) (scan, error) {
	var s scan
	var err error
	if p.Before != nil {
		s.match, err = b.Where(ctx, p.Before)
		if err != nil {
			return s, err
		}
	}
	if p.IDs == nil {
		return s, nil
	}
	if b.schema == nil {
		return s, fmt.Errorf("_id requires a table")
	}
	s.lookup = true
	var seen map[string]bool
	if len(p.IDs) > 1 {
		seen = make(map[string]bool, len(p.IDs))
	}
	for _, x := range p.IDs {
		v, err := b.Value(x)
		if err != nil {
			return s, err
		}
		if v == nil || v == "" {
			continue
		}
		id, ok := v.(string)
		if !ok {
			return s, table.ErrInvalidID
		}
		if seen == nil {
			s.one = id
		} else if !seen[id] {
			seen[id] = true
			s.ids = append(s.ids, id)
		}
	}
	for _, set := range p.Intersect {
		other, err := b.bindAccess(ctx, plan.Access{IDs: set})
		if err != nil {
			return s, err
		}
		if s.one != "" {
			if other.one != s.one && !slices.Contains(other.ids, s.one) {
				s.one = ""
			}
		} else if other.one != "" {
			if slices.Contains(s.ids, other.one) {
				s.one = other.one
			}
			s.ids = nil
		} else {
			matches := make(map[string]struct{}, len(other.ids))
			for _, id := range other.ids {
				matches[id] = struct{}{}
			}
			s.ids = slices.DeleteFunc(s.ids, func(id string) bool { _, ok := matches[id]; return !ok })
		}
	}
	if p.After != nil {
		right, err := b.Where(ctx, p.After)
		if err != nil {
			return s, err
		}
		if left := s.match; left != nil {
			s.match = func(r *table.RowReader) bool { return left(r) && right(r) }
		} else {
			s.match = right
		}
	}
	return s, nil
}

func (s scan) each(ctx context.Context, t *table.Table, catalog *catalog, visit func(table.Row) bool) error {
	if catalog != nil {
		n := len(catalog.rows)
		if d := catalog.data; d != nil {
			n = len(d.Values) / len(d.Columns)
		}
		for i := range n {
			catalog.current = i
			if ctx.Err() != nil || !visit(table.Row{}) {
				break
			}
		}
		return ctx.Err()
	}
	if t == nil {
		visit(table.Row{})
		return ctx.Err()
	}
	if s.lookup {
		ids := s.ids
		if s.one != "" {
			ids = []string{s.one}
		}
		for _, id := range ids {
			row, err := t.Read(ctx, id)
			if table.IsNotFound(err) {
				continue
			}
			if err != nil {
				return err
			}
			if !visit(row) {
				break
			}
		}
	} else {
		for row, err := range t.Each(ctx) {
			if err != nil {
				return err
			}
			if !visit(row) {
				break
			}
		}
	}
	return ctx.Err()
}

// A pool entry is exclusive to one execution, through Rows.Close for a
// stream. Expr's bound readers and VM scratch are not safe to share.
type execution struct {
	binding binder
	group   *aggregate.Plan
	err     error
	entries map[ast.Expr]cachedExpr
	text    []*parameter
}

func (e *execution) reset() {
	e.binding = binder{}
	e.err = nil
	if e.group != nil {
		e.group.Reset()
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
type cachedExpr struct {
	retry bool
	field record.Expression
	args  []*parameter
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
		switch slot.value.(type) {
		case float64:
			f, ok := v.(float64)
			if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
				return false
			}
		case int64:
			if i, ok := v.(int64); !ok || int64(float64(i)) != i {
				return false
			}
		case string:
			if _, ok := v.(string); !ok {
				return false
			}
			b.execution.text = append(b.execution.text, slot)
		case bool:
			if _, ok := v.(bool); !ok {
				return false
			}
		}
		slot.value = v
	}
	return true
}

func (s *Statement) execute(ctx context.Context, b binder, t *table.Table, n *ast.SelectStatement) (Result, error) {
	if s.pool == nil {
		local := b
		return local.selectRows(ctx, t, n, s)
	}
	state := s.pool.Get().(*execution)
	b.execution = state
	b.evalErr = &state.err
	// Keep the binder passed through aggregate.Binder in reusable storage.
	state.binding = b
	out, err := state.binding.selectRows(ctx, t, n, s)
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
