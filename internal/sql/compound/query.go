// Package compound resolves uncorrelated subqueries and single-source query
// stages. Only composed statements need an execution-local copy of the AST.
package compound

import (
	"context"
	"database/sql/driver"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Result is the row-major output of one SELECT.
type Result = record.Result

// Query borrows input rows for the duration of each stage.
type Query struct {
	Select func(context.Context, *ast.SelectStatement, *Result, []driver.NamedValue) (Result, error)
	Meter  *limit.Meter
}

// execution is the visitor shared by all stages of one statement.
type execution struct {
	Query
	ctx    context.Context
	params []driver.NamedValue
	tables map[string]*Result
}

// Run resolves an immutable statement with execution-local bindings.
func (q Query) Run(ctx context.Context, n *ast.SelectStatement, args []driver.NamedValue) (Result, error) {
	// Appending subquery results must never overwrite the caller's arguments.
	x := execution{Query: q, ctx: ctx, params: args[:len(args):len(args)]}
	return x.run(n.Clone())
}

func (q *execution) run(n *ast.SelectStatement) (Result, error) {
	if err := q.ctx.Err(); err != nil {
		return Result{}, err
	}
	if with := n.WithClause; with != nil {
		outer := q.tables
		defer func() { q.tables = outer }()
		if err := q.with(with); err != nil {
			return Result{}, err
		}
		n.WithClause = nil
	}
	if n.Compound == nil {
		return q.part(n)
	}
	return q.compound(n)
}

func (q *execution) with(with *ast.WithClause) error {
	if with.Recursive.IsValid() {
		return fmt.Errorf("recursive CTEs are unsupported")
	}
	outer := q.tables
	q.tables = make(map[string]*Result, len(outer)+len(with.CTEs))
	for _, c := range with.CTEs {
		name := strings.ToLower(c.TableName.Name)
		if _, exists := q.tables[name]; exists {
			return fmt.Errorf("duplicate CTE %s", name)
		}
		q.tables[name] = nil
	}
	for name, result := range outer {
		if _, shadowed := q.tables[name]; !shadowed {
			q.tables[name] = result
		}
	}
	for _, c := range with.CTEs {
		d, err := q.run(c.Select)
		if err != nil {
			return err
		}
		if err := rename(&d, c.Columns); err != nil {
			return err
		}
		q.tables[strings.ToLower(c.TableName.Name)] = &d
	}
	return nil
}

func rename(d *Result, cols []*ast.Ident) error {
	if len(cols) == 0 {
		return nil
	}
	if len(cols) != len(d.Columns) {
		return fmt.Errorf("CTE column count mismatch")
	}
	d.Columns = make([]string, len(cols))
	for i, c := range cols {
		d.Columns[i] = c.Name
	}
	return nil
}

func (q *execution) compound(n *ast.SelectStatement) (Result, error) {
	// SQLite combines compound operators left to right. ORDER and LIMIT
	// belong to the combined relation.
	tail := &ast.SelectStatement{OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
	n.OrderingTerms, n.LimitExpr, n.OffsetExpr = nil, nil, nil
	var out Result
	var prior *ast.SelectStatement
	for n != nil {
		next := n.Compound
		n.Compound = nil
		d, err := q.part(n)
		if err != nil {
			return Result{}, err
		}
		out, err = combine(q.ctx, prior, out, d, q.Meter)
		if err == nil && prior == nil && next.Compound != nil {
			err = setCollations(&out, next)
		}
		if err != nil {
			return Result{}, err
		}
		prior, n = n, next
	}
	if len(tail.OrderingTerms) == 0 && tail.LimitExpr == nil {
		return out, nil
	}
	tail.Columns = []*ast.ResultColumn{{Star: ast.Pos{Line: 1, Column: 1}}}
	tail.Source = source(nil)
	return q.stage(tail, &out)
}

func source(alias *ast.Ident) *ast.QualifiedTableName {
	return &ast.QualifiedTableName{Name: &ast.Ident{Name: "result"}, Alias: alias}
}

func (q *execution) part(n *ast.SelectStatement) (Result, error) {
	if n.Values.IsValid() {
		return q.values(n)
	}
	var input *Result
	switch src := n.Source.(type) {
	case nil:
	case *ast.QualifiedTableName:
		if src.Schema == nil {
			if d, ok := q.tables[strings.ToLower(src.Name.Name)]; ok {
				if d == nil {
					return Result{}, fmt.Errorf("recursive or forward CTE reference %s", src.Name.Name)
				}
				input = d
			}
		}
	case *ast.ParenSource:
		inner, ok := src.X.(*ast.SelectStatement)
		if !ok {
			return Result{}, fmt.Errorf("expected derived SELECT")
		}
		d, err := q.run(inner)
		if err != nil {
			return Result{}, err
		}
		n.Source = source(src.Alias)
		input = &d
	default:
		return Result{}, fmt.Errorf("expected one table per SELECT")
	}
	return q.stage(n, input)
}

func (q *execution) values(n *ast.SelectStatement) (Result, error) {
	// Every tuple has the same projection. Reuse its aliases and plan shape
	// while replacing the expressions with the next row's owned AST nodes.
	width := len(n.ValueLists[0].Exprs)
	row := &ast.SelectStatement{Columns: make([]*ast.ResultColumn, width)}
	for i := range row.Columns {
		row.Columns[i] = &ast.ResultColumn{Alias: &ast.Ident{Name: "column" + strconv.Itoa(i+1)}}
	}
	var out Result
	for _, list := range n.ValueLists {
		if len(list.Exprs) != width {
			return Result{}, fmt.Errorf("different column counts in compound query")
		}
		for j, x := range list.Exprs {
			row.Columns[j].Expr = x
		}
		d, err := q.stage(row, nil)
		if err != nil {
			return Result{}, err
		}
		out, err = combine(q.ctx, nil, out, d, q.Meter)
		if err != nil {
			return Result{}, err
		}
	}
	return out, nil
}

func (q *execution) bind(v any) ast.BindExpr {
	// Negative offsets identify generated slots, outside the source text.
	q.params = append(q.params, driver.NamedValue{Value: v})
	return ast.BindExpr{Name: "?", NamePos: ast.Pos{Offset: -len(q.params)}}
}

func (q *execution) stage(n *ast.SelectStatement, input *Result) (Result, error) {
	if _, err := ast.Walk(q, n); err != nil {
		return Result{}, err
	}
	return q.Select(q.ctx, n, input, q.params)
}

// Predicate resolves uncorrelated subqueries once before a write scans or edits rows.
func (q Query) Predicate(ctx context.Context, where ast.Expr, args []driver.NamedValue) (ast.Expr, []driver.NamedValue, error) {
	x := execution{Query: q, ctx: ctx, params: args[:len(args):len(args)]}
	n := &ast.SelectStatement{WhereExpr: ast.CloneExpr(where)}
	_, err := ast.Walk(&x, n)
	return n.WhereExpr, x.params, err
}

// Replace nested SELECTs with typed parameters, never interpolated SQL.
func (q *execution) Visit(node ast.Node) (ast.Visitor, ast.Node, error) {
	switch v := node.(type) {
	case *ast.Exists:
		d, err := q.run(v.Select)
		return nil, &ast.BoolLit{Value: (len(d.Values) > 0) != v.Not.IsValid()}, err
	case *ast.ExprList:
		if len(v.Exprs) == 1 {
			if sub, ok := v.Exprs[0].(ast.SelectExpr); ok {
				return nil, v, q.list(v, sub)
			}
		}
	case ast.SelectExpr:
		d, err := q.run(v.SelectStatement)
		if err != nil {
			return nil, nil, err
		}
		if len(d.Columns) != 1 {
			return nil, nil, fmt.Errorf("scalar subquery requires a single column")
		}
		if len(d.Values) == 0 {
			return nil, &ast.NullLit{}, nil
		}
		b := q.bind(d.Values[0])
		return nil, &b, nil
	}
	return q, node, nil
}

func (*execution) VisitEnd(node ast.Node) (ast.Node, error) { return node, nil }

func (q *execution) list(list *ast.ExprList, sub ast.SelectExpr) error {
	d, err := q.run(sub.SelectStatement)
	if err != nil {
		return err
	}
	if len(d.Columns) != 1 {
		return fmt.Errorf("IN requires a single column")
	}
	q.params = slices.Grow(q.params, len(d.Values))
	bindings := make([]ast.BindExpr, len(d.Values))
	list.Exprs = make([]ast.Expr, len(bindings))
	for i, v := range d.Values {
		bindings[i] = q.bind(v)
		list.Exprs[i] = &bindings[i]
	}
	return nil
}
