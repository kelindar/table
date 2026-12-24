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
	Select func(context.Context, *ast.SelectStatement, *Result, map[int]driver.NamedValue) (Result, error)
	Meter  *limit.Meter
	params map[int]driver.NamedValue
	next   int
	tables map[string]*Result
}

// Run resolves an immutable statement with execution-local bindings.
func (q Query) Run(ctx context.Context, n *ast.SelectStatement, args []driver.NamedValue) (Result, error) {
	n = n.Clone()
	q.params = make(map[int]driver.NamedValue)
	var offsets []int
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if b, ok := node.(*ast.BindExpr); ok {
			if b.Name != "?" {
				return nil, fmt.Errorf("expected positional ?")
			}
			offsets = append(offsets, b.NamePos.Offset)
		}
		return node, nil
	}), n)
	if err != nil {
		return Result{}, err
	}
	if len(offsets) != len(args) {
		return Result{}, limit.Failure("parameter", fmt.Errorf("expected %d parameters", len(offsets)))
	}
	slices.Sort(offsets)
	for i, pos := range offsets {
		q.params[pos] = args[i]
	}
	return q.run(ctx, n)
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
		if prior == nil {
			out = d
		} else {
			out, err = combine(ctx, prior, out, d, q.Meter)
			if err != nil {
				return Result{}, err
			}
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
	var out Result
	for _, list := range n.ValueLists {
		cols := make([]*ast.ResultColumn, len(list.Exprs))
		for i, x := range list.Exprs {
			cols[i] = &ast.ResultColumn{Expr: x, Alias: &ast.Ident{Name: "column" + strconv.Itoa(i+1)}}
		}
		d, err := q.stage(ctx, &ast.SelectStatement{Columns: cols}, nil)
		if err != nil {
			return Result{}, err
		}
		if out.Columns == nil {
			out = d
		} else {
			out, err = combine(ctx, &ast.SelectStatement{UnionAll: n.Values}, out, d, q.Meter)
			if err != nil {
				return Result{}, err
			}
		}
	}
	return out, nil
}

func (q *Query) bind(v any) *ast.BindExpr {
	q.next--
	q.params[q.next] = driver.NamedValue{Value: v}
	return &ast.BindExpr{Name: "?", NamePos: ast.Pos{Offset: q.next}}
}
func (q *Query) stage(ctx context.Context, n *ast.SelectStatement, input *Result) (Result, error) {
	// Replace nested SELECTs with typed parameters, never interpolated SQL.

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
	if err != nil {
		return Result{}, err
	}
	return q.Select(ctx, n, input, q.params)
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
