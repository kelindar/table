package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/compound"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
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

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Run borrows args until return. Reject execution mode errors before writing.
func (s *Statement) run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool, m *limit.Meter) (Result, error) {
	var out Result
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if query != s.Query {
		return out, fmt.Errorf("use Query for statements returning rows and Exec otherwise")
	}
	if s.Explain {
		return s.explainPlan(), nil
	}
	args, err := s.Arguments(args)
	if err != nil {
		return out, Failure("parameter", err)
	}
	b := binder{options: &e.Options, store: e.Store, args: args, meter: m, validate: s.Validate}
	if n, ok := s.Node.(*ast.SelectStatement); ok && s.Complex {
		q := compound.Query{Meter: m, Select: b.stage}
		out, err := q.Run(ctx, n, args)
		if s.Validate && err == nil {
			return s.explainPlan(), nil
		}
		return out, err
	}
	if s.Catalog {
		if err := b.loadCatalog(ctx, s.Name); err != nil {
			return out, err
		}
	}
	if (s.Catalog || s.Name == "") && s.Node != nil {
		return s.execute(ctx, b, nil, s.Node.(*ast.SelectStatement))
	}
	if s.Node == nil {
		if err := b.done(); err != nil {
			return out, err
		}
		if s.Show != "" {
			return s.inspect(ctx, e)
		}
		if s.Name == "" {
			ids, err := e.Store.Tables(ctx)
			out.Columns = []string{tableColumn}
			for _, id := range ids {
				out.Values = append(out.Values, id)
			}
			return out, err
		}
	}
	cached, ok := e.opened.Load(s.Name)
	handle, _ := cached.(*openedTable)
	if !ok || s.Schema != nil {
		t, err := e.Store.Open(ctx, s.Name, s.Schema)
		if err != nil {
			return out, fmt.Errorf("open %q: %w", s.Name, err)
		}
		handle = &openedTable{t, t.Schema()}
		e.opened.Store(s.Name, handle)
	}
	if s.Schema != nil {
		return out, nil
	}
	t := handle.table
	b.schema = handle.schema
	if _, conflict := b.schema["_id"]; conflict {
		return out, fmt.Errorf("table %q uses reserved column _id", s.Name)
	}
	if s.pool != nil {
		if _, ok := s.Node.(*ast.SelectStatement); !ok {
			state := s.pool.Get().(*execution)
			b.execution = state
			b.evalErr = &state.err
			defer func() { state.reset(); s.pool.Put(state) }()
		}
	}
	switch n := s.Node.(type) {
	case *ast.SelectStatement:
		return s.execute(ctx, b, t, n)
	case *ast.InsertStatement, *ast.UpdateStatement, *ast.DeleteStatement:
		result, err := s.write(ctx, &b, t)
		if err == nil && s.Validate {
			return s.explainPlan(), nil
		}
		return result, err
	}
	names := slices.Sorted(maps.Keys(b.schema))
	if s.ShowCreate {
		var fields []string
		for _, name := range names {
			fields = append(fields, quote(name)+" "+b.schema[name])
		}
		ddl := "CREATE TABLE " + quote(s.Name) + " (" + strings.Join(fields, ", ") + ")"
		return Result{Columns: []string{tableColumn, "sql"}, Values: []any{s.Name, ddl}}, nil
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
	var computed []record.Expression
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
		if !plan.IsValue(xs[i]) {
			if !update {
				b.schema = nil
			}
			f, err := b.Expr(ctx, xs[i])
			b.schema = schema
			if err != nil {
				return nil, err
			}
			if computed == nil {
				computed = make([]record.Expression, len(xs))
			}
			computed[i] = f
			continue
		}
		v, err := b.Value(xs[i])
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
				if f.Kind == "" {
					continue
				}
				v := f.Value(&reader)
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

// Statement combines an immutable plan with execution-local caches.
type Statement struct {
	plan.Statement
	projection *projection
	pool       *sync.Pool
	cacheGroup bool
}

func Parse(sql string) (Statement, error) {
	p, err := plan.Parse(sql)
	return Statement{Statement: p}, err
}
func (s *Statement) explainPlan() Result {
	if s.JSON {
		data, err := json.Marshal(struct {
			Table  string   `json:"table,omitempty"`
			Steps  []string `json:"steps"`
			IDKeys int      `json:"id_keys"`
		}{s.Name, strings.Split(s.Description(), " -> "), len(s.Access.IDs)})
		if err != nil {
			return Result{Columns: []string{planColumn}, Values: []any{nil}}
		}
		return Result{Columns: []string{planColumn}, Kinds: []string{kindJSON}, Values: []any{data}}
	}
	return Result{Columns: []string{planColumn}, Values: []any{s.Description()}}
}

type Result = record.Result
type Options = limit.Options
type Error = limit.Error

func Failure(code string, err error) error { return limit.Failure(code, err) }

func (b *binder) Width() int {
	n := len(b.schema)
	if b.catalog == nil {
		n++
	}
	return n
}
func (b *binder) Has(name string) bool { return b.schema[name] != "" || name == "_id" }
