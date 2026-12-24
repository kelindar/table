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
	Store   *table.Store
	Options Options
	opened  sync.Map
}

type openedTable struct {
	table  *table.Table
	schema table.Schema
}

// Result owns all values and holds no locks.
type Result struct {
	Columns  []string
	Kinds    []string
	Values   []any // Row-major, with len(Columns) entries per row.
	Affected int64
	Next     func([]driver.Value) error
	Release  func()
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Run borrows args until return. Reject execution mode errors before writing.
func (s *Statement) run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool, m *meter) (Result, error) {
	var out Result
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if query != s.query {
		return out, fmt.Errorf("use Query for statements returning rows and Exec otherwise")
	}
	if s.explain {
		return s.explainPlan(), nil
	}
	args, err := s.arguments(args)
	if err != nil {
		return out, Failure("parameter", err)
	}
	b := binder{store: e.Store, args: args, meter: m}
	if s.catalog {
		if err := b.loadCatalog(ctx, s.name); err != nil {
			return out, err
		}
	}
	if (s.catalog || s.name == "") && s.node != nil {
		return s.execute(ctx, &b, nil, s.node.(*ast.SelectStatement))
	}
	if s.node == nil {
		if err := b.done(); err != nil {
			return out, err
		}
		if s.show != "" {
			return s.inspect(ctx, e)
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
	if s.pool != nil {
		if _, ok := s.node.(*ast.SelectStatement); !ok {
			state := s.pool.Get().(*execution)
			b.execution = state
			b.evalErr = &state.err
			defer func() { state.err = nil; s.pool.Put(state) }()
		}
	}
	switch n := s.node.(type) {
	case *ast.SelectStatement:
		return s.execute(ctx, &b, t, n)
	case *ast.InsertStatement:
		return b.insert(ctx, t, n, s.source)
	case *ast.UpdateStatement:
		return b.change(ctx, t, s.access, s.edits, n.ReturningClause, s.window)
	case *ast.DeleteStatement:
		return b.change(ctx, t, s.access, nil, n.ReturningClause, s.window)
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
		if !isValue(xs[i]) {
			if !update {
				b.schema = nil
			}
			f, err := b.expr(ctx, xs[i])
			b.schema = schema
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
