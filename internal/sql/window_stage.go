package sql

import (
	"context"
	"fmt"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/kelindar/table/internal/sql/window"
	ast "github.com/rqlite/sql"
)

type windowPlan struct {
	inner, outer *ast.SelectStatement
	calls        []*ast.Call
	star         bool
	source       *binder
	defs         map[string]*ast.WindowDefinition
	needed       map[string]bool
	reserved     map[*ast.Ident]bool
	aliases      map[string]*ast.ResultColumn
	qualify      *ast.Call
	inWindow     bool
}

func hidden(kind string, i int) string { return fmt.Sprintf("\x00%s%d", kind, i) }

// Project only the inputs referenced by the window stage. Extra columns
// are kept separately so SELECT * never exposes window slots.
func (b *binder) splitWindow(n *ast.SelectStatement) (*windowPlan, error) {
	inner := &ast.SelectStatement{Source: n.Source, WhereExpr: n.WhereExpr, GroupByExprs: n.GroupByExprs, HavingExpr: n.HavingExpr}
	outer := &ast.SelectStatement{Columns: n.Columns, Source: &ast.QualifiedTableName{Name: &ast.Ident{Name: "result"}}, Distinct: n.Distinct, OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
	p := &windowPlan{inner: inner, outer: outer, source: b, needed: make(map[string]bool), reserved: make(map[*ast.Ident]bool)}
	if len(outer.OrderingTerms) > 0 {
		p.aliases = make(map[string]*ast.ResultColumn)
	}
	if len(n.Windows) > 0 {
		p.defs = make(map[string]*ast.WindowDefinition, len(n.Windows))
		for _, w := range n.Windows {
			name := strings.ToLower(w.Name.Name)
			if p.defs[name] != nil {
				return nil, fmt.Errorf("duplicate window %s", name)
			}
			p.defs[name] = w.Definition
		}
	}
	if _, err := ast.Walk(p, outer); err != nil {
		return nil, err
	}
	if outer.WhereExpr != nil {
		outer.OrderingTerms = outer.OrderingTerms[1:]
	}
	switch {
	case p.star && len(inner.GroupByExprs) > 0:
		return nil, fmt.Errorf("explicit columns required for grouped windows")
	case p.star:
		inner.Columns = []*ast.ResultColumn{{Star: ast.Pos{Line: 1, Column: 1}}}
	case len(inner.Columns) == 0:
		inner.Columns = []*ast.ResultColumn{{Expr: &ast.NumberLit{Value: "1"}}}
	}
	if len(p.calls) == 0 {
		return nil, fmt.Errorf("expected window function")
	}
	return p, nil
}

// Collect source fields and move grouped aggregates into the inner query.
// Identifier positions such as function names cannot hold a QUALIFY expression.
func (p *windowPlan) Visit(node ast.Node) (ast.Visitor, ast.Node, error) {
	switch v := node.(type) {
	case *ast.QualifiedRef:
		return nil, nil, fmt.Errorf("unknown table reference %s", v)
	case *ast.QualifiedTableName, *ast.Type:
		return nil, node, nil
	case *ast.OrderingTerm:
		if !p.inWindow {
			return p.order(v)
		}
	case *ast.ResultColumn:
		p.column(v)
	case *ast.CollateExpr:
		p.reserved[v.Collation.Name] = true
	case *ast.Ident:
		if !p.reserved[v] {
			return nil, p.resolve(v), nil
		}
	case *ast.Call:
		return p.call(v)
	}
	return p, node, nil
}

// QUALIFY arrives as the first ordering term. An ordinary ORDER BY
// binds output aliases itself, without projecting a shadowed source field.
func (p *windowPlan) order(term *ast.OrderingTerm) (ast.Visitor, ast.Node, error) {
	x, _, err := record.SortExpr(term.X, nil)
	if err != nil {
		return nil, nil, err
	}
	switch v := x.(type) {
	case *ast.Call:
		if v.Name.Name == "__qualify" && len(v.Args) == 1 && p.outer.OrderingTerms[0].X == v {
			p.qualify = v
		}
	case *ast.Ident:
		if p.aliases[v.Name] != nil {
			return nil, term, nil
		}
	}
	return p, term, nil
}

// Resolve aliases before projecting input columns. A shadowed column
// may not be a legal group key in the inner SELECT.
func (p *windowPlan) resolve(id *ast.Ident) ast.Expr {
	if col := p.aliases[id.Name]; p.qualify != nil && !p.inWindow && col != nil {
		return ast.CloneExpr(col.Expr)
	}
	if !p.needed[id.Name] && p.source.Has(id.Name) {
		p.needed[id.Name] = true
		p.inner.Columns = append(p.inner.Columns, &ast.ResultColumn{Expr: id})
	}
	return id
}

// Keep the original label before rewriting the expression. QUALIFY reads
// the rewritten expression from the same column after the SELECT list.
func (p *windowPlan) column(col *ast.ResultColumn) {
	if col.Star.IsValid() {
		p.star = true
		return
	}
	if _, ok := col.Expr.(*ast.Ident); !ok && col.Alias == nil {
		col.Alias = &ast.Ident{Name: col.Expr.String()}
	}
	p.reserved[col.Alias] = true
	if p.aliases != nil && col.Alias != nil {
		p.aliases[col.Alias.Name] = col
	}
}

func (p *windowPlan) call(v *ast.Call) (ast.Visitor, ast.Node, error) {
	p.reserved[v.Name], p.reserved[v.Schema] = true, true
	if v.Over != nil {
		// Check before expanding a named window, which can reference itself.
		if p.inWindow {
			return nil, nil, fmt.Errorf("nested window function %s", v.Name.Name)
		}
		p.inWindow = true
	}
	switch {
	case v.Over != nil && v.Over.Name != nil:
		d := p.defs[strings.ToLower(v.Over.Name.Name)]
		if d == nil {
			return nil, nil, fmt.Errorf("unknown window %s", v.Over.Name.Name)
		}
		p.reserved[v.Over.Name] = true
		v.Over.Definition = d.Clone()
	case v.Over == nil && aggregate.Name(v.Name.Name) != "":
		name := hidden("aggregate", len(p.inner.Columns))
		p.inner.Columns = append(p.inner.Columns, &ast.ResultColumn{Expr: v, Alias: &ast.Ident{Name: name}})
		return nil, &ast.Ident{Name: name}, nil
	}
	return p, v, nil
}

// Replace a window call only after visiting its input and sort expressions.
func (p *windowPlan) VisitEnd(node ast.Node) (ast.Node, error) {
	if c, ok := node.(*ast.Call); ok && c == p.qualify {
		p.outer.WhereExpr, p.qualify = c.Args[0], nil
	} else if ok && c.Over != nil {
		p.inWindow = false
		name := hidden("window", len(p.calls))
		p.calls = append(p.calls, c)
		return &ast.Ident{Name: name}, nil
	}
	return node, nil
}

func (b *binder) windows(ctx context.Context, t *table.Table, n *ast.SelectStatement) (Result, error) {
	p, err := b.splitWindow(n)
	if err != nil {
		return Result{}, err
	}
	input, err := b.plain(ctx, t, p.inner)
	if err != nil {
		return Result{}, err
	}
	b.useResult(&input)
	b.catalog.extra = make(map[string]Result)
	engine := window.Engine{Binder: b, Current: &b.catalog.current, Size: len(input.Values) / len(input.Columns), Meter: b.meter}
	for i, c := range p.calls {
		result, err := engine.Eval(ctx, c, c.Over.Definition)
		if err != nil {
			return Result{}, err
		}
		if err := b.evalErr; err != nil {
			return Result{}, err
		}
		b.catalog.extra[hidden("window", i)] = result
	}
	return b.plain(ctx, nil, p.outer)
}
