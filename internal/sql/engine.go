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
	Bound   *table.Table
	Options Options
	opened  sync.Map
}

// A bound view is the entire catalog. Never resolve its name through the
// store, which would silently substitute the current table for a version.
func (e *Engine) open(ctx context.Context, name string, schema table.Schema) (*table.Table, error) {
	switch {
	case e.Bound == nil:
		return e.Store.Open(ctx, name, schema)
	case schema != nil:
		return nil, table.ErrReadOnly
	case name != e.Bound.ID():
		return nil, table.ErrNotFound
	}
	return e.Bound, nil
}

func (e *Engine) tables(ctx context.Context) ([]string, error) {
	if e.Bound != nil {
		return []string{e.Bound.ID()}, nil
	}
	return e.Store.Tables(ctx)
}

func (e *Engine) schemas(ctx context.Context) (map[string]table.Schema, error) {
	if t := e.Bound; t != nil {
		return map[string]table.Schema{t.ID(): t.Schema()}, nil
	}
	return e.Store.Schemas(ctx)
}

type openedTable struct {
	table  *table.Table
	schema table.Schema
}

// Share immutable schemas across statements and stages. CREATE must still
// check the requested schema against the one in storage.
func (b *binder) open(ctx context.Context, name string, schema table.Schema) (*table.Table, error) {
	e := b.engine
	cached, _ := e.opened.Load(name)
	if handle, ok := cached.(*openedTable); ok && schema == nil {
		b.schema = handle.schema
		return handle.table, nil
	}

	t, err := e.open(ctx, name, schema)
	if err != nil {
		return nil, fmt.Errorf("open %q: %w", name, err)
	}
	b.schema = t.Schema()
	if _, conflict := b.schema["_id"]; conflict {
		return nil, fmt.Errorf("table %q uses reserved column _id", name)
	}
	e.opened.Store(name, &openedTable{t, b.schema})
	return t, nil
}

func (b *binder) openSource(ctx context.Context, s *plan.Statement) (*table.Table, error) {
	switch {
	case s.Catalog:
		return nil, b.loadCatalog(ctx, s.Name)
	case s.Name == "":
		return nil, nil
	default:
		return b.open(ctx, s.Name, nil)
	}
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// Run borrows args until return. Reject execution mode errors before writing.
func (s *Statement) run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool, m *limit.Meter) (Result, error) {
	var out Result
	switch err := ctx.Err(); {
	case err != nil:
		return out, err
	case query != s.Query:
		return out, fmt.Errorf("use Query for statements returning rows and Exec otherwise")
	case s.Explain:
		return s.explainPlan(), nil
	}
	args, err := s.Arguments(args)
	if err != nil {
		return out, Failure("parameter", err)
	}
	b := binder{engine: e, args: args, meter: m, validate: s.Validate}
	switch {
	case s.Complex:
		n, ok := s.Node.(*ast.SelectStatement)
		if !ok {
			return out, fmt.Errorf("expected a compound SELECT")
		}
		stages := b
		q := compound.Query{Meter: m, Select: stages.stage}
		out, err = q.Run(ctx, n, args)
	case s.Node == nil:
		return s.metadata(ctx, &b)
	default:
		var t *table.Table
		t, err = b.openSource(ctx, &s.Statement)
		if err != nil {
			return out, err
		}
		out, err = s.execute(ctx, b, t)
	}
	if s.Validate && err == nil {
		return s.explainPlan(), nil
	}
	return out, err
}

func (s *Statement) dispatch(ctx context.Context, b *binder, t *table.Table) (Result, error) {
	w := batch{b: b}
	switch n := s.Node.(type) {
	case *ast.SelectStatement:
		return b.selectRows(ctx, t, n, s)
	case *ast.InsertStatement:
		w.insert = true
		if err := w.bindInsert(ctx, n, s.Source); err != nil {
			return Result{}, err
		}
		return w.run(ctx, t, s, n.ReturningClause)
	case *ast.UpdateStatement:
		if err := w.bind(ctx, s.Edits.Cols, []*ast.ExprList{{Exprs: s.Edits.Values}}); err != nil {
			return Result{}, err
		}
		return w.run(ctx, t, s, n.ReturningClause)
	case *ast.DeleteStatement:
		return w.run(ctx, t, s, n.ReturningClause)
	}
	return Result{}, fmt.Errorf("unsupported SQL statement %T", s.Node)
}

func (s *Statement) metadata(ctx context.Context, b *binder) (Result, error) {
	var out Result
	e := b.engine

	switch {
	case s.Show != "":
		return s.inspect(ctx, e)
	case s.Name == "":
		ids, err := e.tables(ctx)
		out.Columns = []string{tableColumn}
		for _, id := range ids {
			out.Values = append(out.Values, id)
		}
		return out, err
	}

	if _, err := b.open(ctx, s.Name, s.Schema); err != nil || s.Schema != nil {
		return out, err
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
	out.Values = append(out.Values, "_id", plainText)
	for _, name := range names {
		out.Values = append(out.Values, name, b.schema[name])
	}
	return out, nil
}

// Statement combines an immutable plan with execution-local caches.
type Statement struct {
	plan.Statement
	pool *sync.Pool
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
	if b.catalog != nil {
		return len(b.catalog.data.Columns)
	}
	return len(b.schema) + 1
}

func (b *binder) Has(name string) bool {
	if b.catalog != nil {
		return slices.Contains(b.catalog.data.Columns, name)
	}
	return b.schema != nil && (b.schema[name] != "" || name == "_id")
}
