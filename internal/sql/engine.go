package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

// Engine shares immutable table handles across pooled connections.
type Engine struct {
	Store  *table.Store
	opened sync.Map
}

type openedTable struct {
	table  *table.Table
	schema table.Schema
}

// Result owns all values and holds no locks.
type Result struct {
	Columns  []string
	Values   []any // Row-major, with len(Columns) entries per row.
	Affected int64
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Run borrows args until return. Reject execution mode errors before writing.
func (s Statement) Run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool) (Result, error) {
	var out Result
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if query != s.query {
		return out, fmt.Errorf("use Query for statements returning rows and Exec otherwise")
	}
	b := binder{store: e.Store, args: args}
	if s.node == nil {
		if err := b.done(); err != nil {
			return out, err
		}
		if s.name == "" {
			ids, err := e.Store.Tables(ctx)
			out.Columns = []string{"table"}
			for _, id := range ids {
				out.Values = append(out.Values, id)
			}
			return out, err
		}
	}
	cached, ok := e.opened.Load(s.name)
	handle, _ := cached.(*openedTable)
	if !ok || s.schema != nil {
		t, err := e.Store.Open(ctx, s.name, s.schema)
		if err != nil {
			return out, fmt.Errorf("open %q: %w", s.name, err)
		}
		handle = &openedTable{t, t.Schema()}
		e.opened.Store(s.name, handle)
	}
	if s.schema != nil {
		return out, nil
	}
	t := handle.table
	b.schema = handle.schema
	if _, conflict := b.schema["_id"]; conflict {
		return out, fmt.Errorf("table %q uses reserved column _id", s.name)
	}
	switch n := s.node.(type) {
	case *ast.SelectStatement:
		return b.selectRows(ctx, t, n, s.grouped)
	case *ast.InsertStatement:
		return b.insert(ctx, t, n)
	case *ast.UpdateStatement:
		return b.change(ctx, t, n.WhereExpr, n.Assignments)
	case *ast.DeleteStatement:
		return b.change(ctx, t, n.WhereExpr, nil)
	}
	names := slices.Sorted(maps.Keys(b.schema))
	if s.showCreate {
		var fields []string
		for _, name := range names {
			fields = append(fields, quote(name)+" "+b.schema[name])
		}
		ddl := "CREATE TABLE " + quote(s.name) + " (" + strings.Join(fields, ", ") + ")"
		return Result{Columns: []string{"table", "sql"}, Values: []any{s.name, ddl}}, nil
	}
	out.Columns = []string{"field", "type"}
	out.Values = append(out.Values, "_id", "TEXT")
	for _, name := range names {
		out.Values = append(out.Values, name, b.schema[name])
	}
	return out, nil
}

func (b *binder) values(ctx context.Context, cols []*ast.Ident, xs []ast.Expr, update bool) (func(*table.Row) error, error) {
	if len(cols) != len(xs) {
		return nil, fmt.Errorf("column and value counts differ")
	}
	vals := make([]any, len(xs))
	var computed []expression
	schema := b.schema
	assign := func(i int, v any) error {
		name := cols[i].Name
		if v == nil {
			return fmt.Errorf("cannot store SQL NULL in %q: %w", name, table.ErrInvalidValue)
		}
		if text, ok := v.(string); ok && schema[name] == "JSON" {
			v = []byte(text)
		}
		vals[i] = v
		return nil
	}
	seen := make(map[string]bool, len(cols))
	for i, col := range cols {
		if b.schema[col.Name] == "" || seen[col.Name] {
			return nil, fmt.Errorf("invalid or duplicate column %q", col.Name)
		}
		seen[col.Name] = true
		if update && !isValue(xs[i]) {
			f, err := b.expr(ctx, xs[i])
			if err != nil {
				return nil, err
			}
			if computed == nil {
				computed = make([]expression, len(xs))
			}
			computed[i] = f
			continue
		}
		v, err := b.value(xs[i])
		if err != nil {
			return nil, err
		}
		if err := assign(i, v); err != nil {
			return nil, err
		}
	}
	failure := b.evalErr
	return func(row *table.Row) error {
		// Every assignment reads the same pre-update row.
		if computed != nil {
			var reader table.RowReader
			reader.Reset(*row)
			for i, f := range computed {
				if f.kind == "" {
					continue
				}
				v := f.value(&reader)
				if failure != nil && *failure != nil {
					return *failure
				}
				if err := assign(i, v); err != nil {
					return err
				}
			}
		}
		for i, col := range cols {
			if err := row.Set(col.Name, vals[i]); err != nil {
				return err
			}
		}
		return nil
	}, nil
}

func (b *binder) insert(ctx context.Context, t *table.Table, n *ast.InsertStatement) (Result, error) {
	var out Result
	edit, err := b.values(ctx, n.Columns, n.ValueLists[0].Exprs, false)
	if err != nil {
		return out, err
	}
	var returning []expression
	if n.ReturningClause != nil {
		// Do not introduce a new evaluation failure after a write is durable.
		for _, col := range n.ReturningClause.Columns {
			if col.Star.IsValid() {
				continue
			}
			switch x := col.Expr.(type) {
			case *ast.Ident:
				continue
			case *ast.Call:
				if strings.EqualFold(x.Name.Name, "cosine_distance") {
					continue
				}
			}
			return out, fmt.Errorf("RETURNING requires columns or cosine_distance")
		}
		returning, err = b.project(ctx, n.ReturningClause.Columns, &out)
		if err != nil {
			return out, err
		}
	}
	if err = b.done(); err != nil {
		return out, err
	}
	row, receipt := t.Insert(ctx, edit)
	if err := receipt.Wait(); err != nil {
		return out, err
	}
	out.Affected = 1
	if returning != nil {
		var reader table.RowReader
		reader.Reset(row)
		out.appendRow(&reader, returning)
	}
	return out, nil
}

func idFilter(x ast.Expr) ast.Expr {
	n, ok := x.(*ast.BinaryExpr)
	if !ok || n.Op != ast.EQ {
		return nil
	}
	col, ok := n.X.(*ast.Ident)
	if !ok || col.Name != "_id" {
		return nil
	}
	return n.Y
}

func (b *binder) change(ctx context.Context, t *table.Table, where ast.Expr, set []*ast.Assignment) (Result, error) {
	var out Result
	var edit func(*table.Row) error
	var err error
	if set != nil {
		var cols []*ast.Ident
		var values []ast.Expr
		for _, a := range set {
			if len(a.Columns) != 1 {
				return out, fmt.Errorf("expected single column assignment")
			}
			cols = append(cols, a.Columns[0])
			values = append(values, a.Expr)
		}
		edit, err = b.values(ctx, cols, values, true)
		if err != nil {
			return out, err
		}
	}
	x := idFilter(where)
	if x == nil {
		return out, fmt.Errorf("UPDATE and DELETE require WHERE _id = ?")
	}
	v, err := b.value(x)
	if err != nil {
		return out, err
	}
	id, ok := v.(string)
	if !ok || id == "" {
		return out, table.ErrInvalidID
	}
	if err = b.done(); err != nil {
		return out, err
	}
	var receipt table.Receipt
	if edit == nil {
		receipt = t.Delete(ctx, id)
	} else {
		_, receipt = t.Write(ctx, id, edit)
	}
	if err = receipt.Wait(); table.IsNotFound(err) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out.Affected = 1
	return out, nil
}
