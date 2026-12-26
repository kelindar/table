// Package compound resolves uncorrelated subqueries and single-source query
// stages. Only composed statements need an execution-local copy of the AST.
package compound

import (
	"context"
	"database/sql/driver"
	"fmt"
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
	params []driver.NamedValue
	tables map[string]*Result
}

// Run resolves an immutable statement with execution-local bindings.
func (q Query) Run(ctx context.Context, n *ast.SelectStatement, args []driver.NamedValue) (Result, error) {
	// Appending subquery results must never overwrite the caller's arguments.
	q.params = args[:len(args):len(args)]
	return q.run(ctx, n.Clone())
}

func (q *Query) run(ctx context.Context, n *ast.SelectStatement) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if with := n.WithClause; with != nil {
		outer := q.tables
		defer func() { q.tables = outer }()
		if err := q.with(ctx, with); err != nil {
			return Result{}, err
		}
		n.WithClause = nil
	}
	if n.Compound == nil {
		return q.part(ctx, n)
	}
	return q.compound(ctx, n)
}

func (q *Query) with(ctx context.Context, with *ast.WithClause) error {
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
		d, err := q.run(ctx, c.Select)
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

func (q *Query) compound(ctx context.Context, n *ast.SelectStatement) (Result, error) {
	// SQLite combines compound operators left to right. ORDER and LIMIT
	// belong to the combined relation.
	tail := &ast.SelectStatement{OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
	n.OrderingTerms, n.LimitExpr, n.OffsetExpr = nil, nil, nil
	var out Result
	var prior *ast.SelectStatement
	for n != nil {
		next := n.Compound
		n.Compound = nil
		d, err := q.part(ctx, n)
		if err != nil {
			return Result{}, err
		}
		out, err = combine(ctx, prior, out, d, q.Meter)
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
	return q.stage(ctx, tail, &out)
}

func source(alias *ast.Ident) *ast.QualifiedTableName {
	return &ast.QualifiedTableName{Name: &ast.Ident{Name: "result"}, Alias: alias}
}

func (q *Query) part(ctx context.Context, n *ast.SelectStatement) (Result, error) {
	if n.Values.IsValid() {
		return q.values(ctx, n)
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
		d, err := q.run(ctx, inner)
		if err != nil {
			return Result{}, err
		}
		n.Source = source(src.Alias)
		input = &d
	default:
		return Result{}, fmt.Errorf("expected one table per SELECT")
	}
	return q.stage(ctx, n, input)
}

func (q *Query) values(ctx context.Context, n *ast.SelectStatement) (Result, error) {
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
		d, err := q.stage(ctx, row, nil)
		if err != nil {
			return Result{}, err
		}
		out, err = combine(ctx, nil, out, d, q.Meter)
		if err != nil {
			return Result{}, err
		}
	}
	return out, nil
}

func (q *Query) bind(v any) *ast.BindExpr {
	// Negative offsets identify generated slots, outside the source text.
	q.params = append(q.params, driver.NamedValue{Value: v})
	return &ast.BindExpr{Name: "?", NamePos: ast.Pos{Offset: -len(q.params)}}
}
func (q *Query) stage(ctx context.Context, n *ast.SelectStatement, input *Result) (Result, error) {
	if err := q.resolve(ctx, n); err != nil {
		return Result{}, err
	}
	return q.Select(ctx, n, input, q.params)
}

// Predicate resolves uncorrelated subqueries once before a write scans or edits rows.
func (q Query) Predicate(ctx context.Context, where ast.Expr, args []driver.NamedValue) (ast.Expr, []driver.NamedValue, error) {
	q.params = args[:len(args):len(args)]
	n := &ast.SelectStatement{WhereExpr: ast.CloneExpr(where)}
	err := q.resolve(ctx, n)
	return n.WhereExpr, q.params, err
}

// Replace nested SELECTs with typed parameters, never interpolated SQL.
func (q *Query) resolve(ctx context.Context, n *ast.SelectStatement) error {
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		switch v := node.(type) {
		case *ast.Exists:
			d, err := q.run(ctx, v.Select)
			if err != nil {
				return nil, err
			}
			return &ast.BoolLit{Value: (len(d.Values) > 0) != v.Not.IsValid()}, nil
		case *ast.ExprList:
			return v, q.list(ctx, v)
		case ast.SelectExpr:
			d, err := q.run(ctx, v.SelectStatement)
			if err != nil {
				return nil, err
			}
			if len(d.Columns) != 1 {
				return nil, fmt.Errorf("scalar subquery requires a single column")
			}
			if len(d.Values) == 0 {
				return &ast.NullLit{}, nil
			}
			return q.bind(d.Values[0]), nil

		}
		return node, nil
	}), n)
	return err
}

func (q *Query) list(ctx context.Context, list *ast.ExprList) error {
	if len(list.Exprs) != 1 {
		return nil
	}
	sub, ok := list.Exprs[0].(ast.SelectExpr)
	if !ok {
		return nil
	}
	d, err := q.run(ctx, sub.SelectStatement)
	if err != nil {
		return err
	}
	if len(d.Columns) != 1 {
		return fmt.Errorf("IN requires a single column")
	}
	list.Exprs = make([]ast.Expr, len(d.Values))
	for i, v := range d.Values {
		list.Exprs[i] = q.bind(v)
	}
	return nil
}
