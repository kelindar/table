package sql

import (
	"context"
	"fmt"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/window"
	ast "github.com/rqlite/sql"
)

func hasWindows(n *ast.SelectStatement) bool {
	found := len(n.Windows) > 0
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.Call); ok && (c.Over != nil && c.Name.Name != "__table_order" || c.Name.Name == "__qualify") {
			found = true
		}
		return node, nil
	}), n)
	return err == nil && found
}

type windowPlan struct {
	inner, outer *ast.SelectStatement
	defs         map[string]*ast.WindowDefinition
	needed       map[string]bool
	calls        []*ast.Call
}

func hidden(kind string, i int) string { return fmt.Sprintf("\x00%s%d", kind, i) }

// Project only the inputs referenced by the window stage. Extra columns
// are kept separately so SELECT * never exposes window slots.
func splitWindow(n *ast.SelectStatement) (windowPlan, error) {
	inner := &ast.SelectStatement{Source: n.Source, WhereExpr: n.WhereExpr, GroupByExprs: n.GroupByExprs, HavingExpr: n.HavingExpr}
	outer := &ast.SelectStatement{Columns: n.Columns, Source: &ast.QualifiedTableName{Name: &ast.Ident{Name: "result"}}, Distinct: n.Distinct, OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
	if len(outer.OrderingTerms) > 0 {
		if marker, ok := outer.OrderingTerms[0].X.(*ast.Call); ok && marker.Name.Name == "__qualify" && len(marker.Args) == 1 {
			outer.WhereExpr = marker.Args[0]
			outer.OrderingTerms = outer.OrderingTerms[1:]
		}
	}

	p := windowPlan{inner: inner, outer: outer, defs: make(map[string]*ast.WindowDefinition), needed: make(map[string]bool)}
	for _, v := range n.Windows {
		name := strings.ToLower(v.Name.Name)
		if p.defs[name] != nil {
			return p, fmt.Errorf("duplicate window %s", name)
		}
		p.defs[name] = v.Definition
	}
	return p, nil
}

func (p *windowPlan) collect(b *binder) ast.VisitFunc {
	return func(node ast.Node) (ast.Node, error) {
		switch v := node.(type) {
		case *ast.Ident:
			if b.Has(v.Name) && !p.needed[v.Name] && b.schema != nil {
				p.needed[v.Name] = true
				p.inner.Columns = append(p.inner.Columns, &ast.ResultColumn{Expr: v})
			}
		case *ast.Call:
			switch {
			case v.Over != nil && v.Over.Name != nil:
				d := p.defs[strings.ToLower(v.Over.Name.Name)]
				if d == nil {
					return nil, fmt.Errorf("unknown window %s", v.Over.Name.Name)
				}
				v.Over.Definition = d.Clone()
			case v.Over == nil && aggregate.Name(v.Name.Name) != "":
				name := hidden("aggregate", len(p.inner.Columns))
				p.inner.Columns = append(p.inner.Columns, &ast.ResultColumn{Expr: v, Alias: &ast.Ident{Name: name}})
				return &ast.Ident{Name: name}, nil
			}
		}
		return node, nil
	}
}

func (p *windowPlan) project(b *binder) error {
	star := false
	inner, outer := p.inner, p.outer
	for _, col := range outer.Columns {
		if col.Star.IsValid() {
			star = true
			continue
		}
		if _, ok := col.Expr.(*ast.Ident); !ok && col.Alias == nil {
			col.Alias = &ast.Ident{Name: col.Expr.String()}
		}
	}
	if _, err := ast.Walk(p.collect(b), outer); err != nil {
		return err
	}
	switch {
	case star && len(inner.GroupByExprs) > 0:
		return fmt.Errorf("explicit columns required for grouped windows")
	case star:
		inner.Columns = []*ast.ResultColumn{{Star: ast.Pos{Line: 1, Column: 1}}}
	case len(inner.Columns) == 0:
		inner.Columns = []*ast.ResultColumn{{Expr: &ast.NumberLit{Value: "1"}}}
	}
	return p.extract()
}

func (p *windowPlan) extract() error {
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.Call); ok && c.Over != nil {
			name := hidden("window", len(p.calls))
			p.calls = append(p.calls, c)

			return &ast.Ident{Name: name}, nil
		}
		return node, nil
	}), p.outer)
	if err != nil {
		return err
	}
	if len(p.calls) == 0 {
		return fmt.Errorf("expected window function")
	}

	return p.resolveAliases()
}

func (p *windowPlan) resolveAliases() error {
	outer := p.outer
	if outer.WhereExpr == nil {
		return nil
	}
	aliases := map[string]ast.Expr{}
	for _, col := range outer.Columns {
		if col.Alias != nil {
			aliases[col.Alias.Name] = col.Expr
		}
	}
	// Resolve only column references, never function or type names. A
	// replacement may itself mention an output alias, so do not revisit it.
	reserved := map[*ast.Ident]bool{}
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		switch v := node.(type) {
		case *ast.Call:
			reserved[v.Name] = true
		case *ast.Type:
			reserved[v.Name] = true
		}
		return node, nil
	}), outer.WhereExpr)
	if err != nil {
		return err
	}
	x, err := ast.Walk(ast.VisitEndFunc(func(node ast.Node) (ast.Node, error) {
		if id, ok := node.(*ast.Ident); ok && !reserved[id] && aliases[id.Name] != nil {
			return ast.CloneExpr(aliases[id.Name]), nil
		}
		return node, nil
	}), outer.WhereExpr)
	if err != nil {
		return err
	}
	expr, ok := x.(ast.Expr)
	if !ok {
		return fmt.Errorf("expected QUALIFY expression")
	}
	outer.WhereExpr = expr
	return nil
}

func (b *binder) windows(ctx context.Context, t *table.Table, n *ast.SelectStatement) (Result, error) {
	p, err := splitWindow(n)
	if err != nil {
		return Result{}, err
	}
	if err = p.project(b); err != nil {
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
		if err := b.err(); err != nil {
			return Result{}, err
		}
		b.catalog.extra[hidden("window", i)] = result
	}
	return b.plain(ctx, nil, p.outer)
}
