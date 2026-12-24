package sql

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

// A prepared statement can share schema-bound column readers. Anything
// containing parameters or VM scratch space stays local to the execution.
type projection struct {
	once    sync.Once
	wide    *widePlan
	fields  []expression
	columns []string
	kinds   []string
	err     error
}

func (s *Statement) Prepare() {
	n, ok := s.node.(*ast.SelectStatement)
	if !ok {
		switch s.node.(type) {
		case *ast.UpdateStatement, *ast.DeleteStatement, *ast.InsertStatement:
			s.pool = &sync.Pool{New: newExecution}
		}
		return
	}
	if s.catalog {
		return
	}
	if !s.grouped && !n.Distinct.IsValid() && directProjection(n) {
		s.projection = &projection{}
	}
	// A direct lookup or plain projection has no VM state to lease.
	if (s.projection != nil || countAll(n)) && s.access.before == nil && s.access.after == nil && len(n.OrderingTerms) == 0 {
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

func (p *projection) bind(ctx context.Context, b *binder, n *ast.SelectStatement, out *Result) ([]expression, error) {
	if p == nil {
		return b.project(ctx, n.Columns, out)
	}
	p.once.Do(func() {
		var result Result
		p.fields, p.err = b.project(ctx, n.Columns, &result)
		p.columns = result.Columns
		p.kinds = result.Kinds
		p.wide = planWide(p.fields)
	})
	out.Columns = p.columns
	out.Kinds = p.kinds
	return p.fields, p.err
}

// Split one ID constraint out of a conjunction. Keep both sides in source
// order so positional bindings and embedded vectors are consumed exactly once.
type access struct {
	before, after ast.Expr
	ids           []ast.Expr
	intersect     [][]ast.Expr
}

func and(x, y ast.Expr) ast.Expr {
	if x == nil {
		return y
	}
	if y == nil {
		return x
	}
	return &ast.BinaryExpr{X: x, Op: ast.AND, Y: y}
}

func planAccess(x ast.Expr) access {
	if p, ok := x.(*ast.ParenExpr); ok {
		return planAccess(p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return access{before: x}
	}
	id := func(x ast.Expr) bool { v, ok := x.(*ast.Ident); return ok && v.Name == "_id" }
	switch n.Op {
	case ast.OR:
		left, right := planAccess(n.X), planAccess(n.Y)
		if left.intersect == nil && right.intersect == nil && left.ids != nil && right.ids != nil && left.before == nil && left.after == nil && right.before == nil && right.after == nil {
			return access{ids: append(append([]ast.Expr(nil), left.ids...), right.ids...)}
		}
	case ast.AND:
		if p := planAccess(n.X); p.ids != nil {
			if p.after == nil {
				if right := planAccess(n.Y); right.ids != nil && right.before == nil {
					p.intersect = append(p.intersect, right.ids)
					p.intersect = append(p.intersect, right.intersect...)
					p.after = right.after
					return p
				}
			}
			p.after = and(p.after, n.Y)
			return p
		}
		if p := planAccess(n.Y); p.ids != nil {
			p.before = and(n.X, p.before)
			return p
		}
	case ast.EQ:
		if id(n.X) && isValue(n.Y) {
			return access{ids: []ast.Expr{n.Y}}
		}
		if id(n.Y) && isValue(n.X) {
			return access{ids: []ast.Expr{n.X}}
		}
	case ast.IN:
		if list, ok := n.Y.(*ast.ExprList); id(n.X) && ok && len(list.Exprs) > 0 {
			for _, v := range list.Exprs {
				if !isValue(v) {
					return access{before: x}
				}
			}
			return access{ids: list.Exprs}
		}
	}
	return access{before: x}
}

type scan struct {
	match  predicate
	one    string
	ids    []string
	lookup bool
}

func (p access) bind(ctx context.Context, b *binder) (scan, error) {
	var s scan
	var err error
	if p.before != nil {
		s.match, err = b.where(ctx, p.before)
		if err != nil {
			return s, err
		}
	}
	if p.ids == nil {
		return s, nil
	}
	if b.schema == nil {
		return s, fmt.Errorf("_id requires a table")
	}
	s.lookup = true
	var seen map[string]bool
	if len(p.ids) > 1 {
		seen = make(map[string]bool, len(p.ids))
	}
	for _, x := range p.ids {
		v, err := b.value(x)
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
	for _, set := range p.intersect {
		other, err := (access{ids: set}).bind(ctx, b)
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
	if p.after != nil {
		right, err := b.where(ctx, p.after)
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
		for i := range catalog.rows {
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

func (s Statement) explainPlan() Result {
	steps := []string{}
	switch {
	case countPlan(s):
		steps = append(steps, "VISIBLE COUNT "+s.name)
	case s.catalog:
		steps = append(steps, "CATALOG "+s.name)
	case s.name == "":
		steps = append(steps, "CONSTANT ROW")
	case s.access.ids != nil:
		steps = append(steps, fmt.Sprintf("SEARCH %s USING _id (%d keys)", s.name, len(s.access.ids)))
	default:
		steps = append(steps, "SCAN "+s.name)
	}
	if len(s.access.intersect) > 0 {
		steps = append(steps, "INTERSECT _id")
	}
	if s.access.before != nil || s.access.after != nil {
		steps = append(steps, "FILTER")
	}
	if s.window != nil {
		if len(s.window.OrderingTerms) > 0 {
			steps = append(steps, "TOP N")
		}
		steps = append(steps, "LIMIT")
	}
	switch n := s.node.(type) {
	case *ast.SelectStatement:
		if len(n.GroupByExprs) > 0 {
			steps = append(steps, "HASH GROUP BY")
		} else if s.grouped || countAll(n) {
			steps = append(steps, "AGGREGATE")
		}
		if n.HavingExpr != nil {
			steps = append(steps, "HAVING")
		}
		if n.Distinct.IsValid() {
			steps = append(steps, "DISTINCT")
		}
		if len(n.OrderingTerms) > 0 {
			if n.LimitExpr != nil {
				steps = append(steps, "TOP N")
			} else {
				steps = append(steps, "SORT")
			}
		} else if !s.grouped && !n.Distinct.IsValid() && !countAll(n) && s.access.ids == nil && s.name != "" && !s.catalog {
			steps = append(steps, "STREAM")
		}
		if n.LimitExpr != nil {
			steps = append(steps, "LIMIT")
		}
	case *ast.InsertStatement:
		steps = nil
		if s.source != nil {
			steps = append(steps, s.source.explainPlan().Values[0].(string))
		}
		steps = append(steps, "INSERT "+s.name)
	case *ast.UpdateStatement:
		steps = append(steps, "UPDATE")
	case *ast.DeleteStatement:
		steps = append(steps, "DELETE")
	}
	return Result{Columns: []string{"plan"}, Values: []any{strings.Join(steps, " -> ")}}
}

func countPlan(s Statement) bool {
	n, ok := s.node.(*ast.SelectStatement)
	return ok && s.name != "" && !s.catalog && n.WhereExpr == nil && !s.grouped && !n.Distinct.IsValid() && countAll(n)
}
func countAll(n *ast.SelectStatement) bool {
	if len(n.Columns) != 1 {
		return false
	}
	c, ok := n.Columns[0].Expr.(*ast.Call)
	return ok && strings.EqualFold(c.Name.Name, "count") && c.Star.IsValid() && c.Schema == nil && c.Filter == nil && c.Over == nil && !c.Distinct.IsValid()
}

func qualify(node ast.Statement) error {
	var source *ast.QualifiedTableName
	switch n := node.(type) {
	case *ast.SelectStatement:
		source, _ = n.Source.(*ast.QualifiedTableName)
	case *ast.UpdateStatement:
		source = n.Table
	case *ast.DeleteStatement:
		source = n.Table
	case *ast.InsertStatement:
		if n.Select != nil {
			return qualify(n.Select)
		}
		source = &ast.QualifiedTableName{Name: n.Table}
	}
	if source == nil {
		return nil
	}
	name := source.Name.Name
	if source.Alias != nil {
		name = source.Alias.Name
	}
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.ResultColumn); ok {
			if ref, ok := c.Expr.(*ast.QualifiedRef); ok && ref.Star.IsValid() && ref.Schema == nil && ref.Table.Name == name {
				c.Star = ref.Star
				c.Expr = nil
			}
		}
		if ref, ok := node.(*ast.QualifiedRef); ok {
			if ref.Schema != nil || ref.Table.Name != name || ref.Column == nil {
				return nil, fmt.Errorf("unknown table reference %s", ref)
			}
			return ref.Column, nil
		}
		return node, nil
	}), node)
	return err
}

// A pool entry is exclusive to one execution, through Rows.Close for a
// stream. Expr's bound readers and VM scratch are not safe to share.
type execution struct {
	err     error
	entries map[ast.Expr]cachedExpr
	text    []*parameter
}

func (e *execution) reset() {
	e.err = nil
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
	field expression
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

func (s *Statement) execute(ctx context.Context, b *binder, t *table.Table, n *ast.SelectStatement) (Result, error) {
	if s.pool == nil {
		return b.selectRows(ctx, t, n, s)
	}
	state := s.pool.Get().(*execution)
	b.execution = state
	b.evalErr = &state.err
	out, err := b.selectRows(ctx, t, n, s)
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
