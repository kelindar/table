package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

type selectMode uint8

const (
	directSelect selectMode = iota
	nestedSelect
	writeCandidates
)

// Bind arguments in SQL text order, before entering any scan or write callback.
type binder struct {
	meter  *limit.Meter
	match  record.Predicate
	reader *table.RowReader
	// Compiled scalar readers borrow the row only while their runner executes.
	current       *table.RowReader
	evalErr       error
	mode          selectMode
	validate      bool
	shareDistance bool
	distance      *distanceInput
	catalog       *catalog
	execution     *execution
	engine        *Engine
	schema        table.Schema
	args          []driver.NamedValue
	now           *time.Time
}

func (b *binder) accept(reader *table.RowReader, row *table.Row) (bool, error) {
	reader.Reset(*row)
	if err := b.meter.Scan(); err != nil {
		return false, err
	}
	keep := b.match == nil || b.match(reader)
	if err := b.evalErr; err != nil {
		return false, err
	}
	if keep && b.meter != nil {
		b.meter.Matched++
	}
	return keep, nil
}

func (b *binder) Value(x ast.Expr) (any, error) {
	if n, ok := x.(*ast.BindExpr); ok {
		var v any
		switch pos := n.NamePos.Offset; {
		case pos < 0: // Indexed at planning time or supplied by a subquery.
			v = b.args[-pos-1].Value
		case n.Name != "?" || len(b.args) == 0:
			return nil, Failure("parameter", fmt.Errorf("expected argument for positional ? placeholder"))
		default:
			v, b.args = b.args[0].Value, b.args[1:]
		}
		if raw, ok := v.([]byte); ok {
			v = slices.Clone(raw)
		}
		if a, ok := v.(float64); ok && (math.IsNaN(a) || math.IsInf(a, 0)) {
			return nil, table.ErrInvalidValue
		}
		return v, nil
	}
	return expr.Literal(x)
}

func read[T any](name, kind string) record.Expression {
	return record.Expression{Name: name, Kind: kind, Read: func(r *table.RowReader) any {
		return record.Box(r.Get[T](name))
	}}
}

func (b *binder) field(name string) (record.Expression, error) {
	if b.catalog != nil {
		return b.catalog.field(name)
	}
	typ, _, _ := strings.Cut(b.schema[name], " CHECK (")
	switch {
	case name == "_id" && b.schema != nil:
		return record.Expression{Name: name, Kind: "text", Read: func(r *table.RowReader) any { return r.ID() }}, nil
	case typ == "TEXT":
		return read[string](name, "text"), nil
	case typ == "INTEGER":
		return record.Expression{Name: name, Kind: "integer", Integer: func(r *table.RowReader) (int64, bool) { return r.Get[int64](name) }}, nil
	case typ == "BOOLEAN":
		return read[bool](name, "boolean"), nil
	case typ == "BLOB":
		return read[[]byte](name, "blob"), nil
	case typ == "JSON":
		return read[[]byte](name, "json"), nil
	case typ == "REAL":
		return record.Expression{Name: name, Kind: "number", Number: func(r *table.RowReader) (float64, bool) { return r.Get[float64](name) }}, nil
	case typ == "DATETIME":
		return read[time.Time](name, "date"), nil
	case strings.HasPrefix(typ, "VECTOR"):
		return record.Expression{Name: name, Kind: "vector", Read: func(r *table.RowReader) any {
			v, ok := r.Get[[]float32](name)
			if !ok {
				return nil
			}
			return slices.Clone(v)
		}}, nil
	}
	return record.Expression{}, Failure("column", fmt.Errorf("unknown column %q%s", name, expr.Suggest(name, slices.Sorted(maps.Keys(b.schema)))))
}

func (b *binder) Expr(ctx context.Context, x ast.Expr) (record.Expression, error) {
	switch n := x.(type) {
	case *ast.Ident:
		field, err := b.field(n.Name)
		if e, ok := err.(*Error); ok {
			e.Line, e.Column = n.NamePos.Line, n.NamePos.Column
		}
		return field, err
	case *ast.Call:
		if expr.VectorFunction(n.Name.Name) {
			return b.vector(ctx, n)
		}
	}
	return b.compiled(ctx, x)
}

// Only push a leading conjunction. Skipping a row before an earlier
// expression runs could suppress an evaluation error or change short circuiting.
func (b *binder) bitmapFilters(x ast.Expr, out *[]column.Filter) bool {
	bit := 1
	switch n := x.(type) {
	case *ast.ParenExpr:
		return b.bitmapFilters(n.X, out)
	case *ast.BinaryExpr:
		if n.Op == ast.AND {
			return b.bitmapFilters(n.X, out) && b.bitmapFilters(n.Y, out)
		}
		v, ok := n.Y.(*ast.BoolLit)
		if n.Op != ast.EQ || !ok {
			return false
		}
		if !v.Value {
			bit = 0
		}
		x = n.X
	}
	col, ok := x.(*ast.Ident)
	if !ok || !strings.HasPrefix(b.schema[col.Name], "BOOLEAN") {
		return false
	}
	*out = append(*out, column.Filter{Name: col.Name, Bit: bit})
	return true
}

func (b *binder) Where(ctx context.Context, x ast.Expr) (record.Predicate, error) {
	switch n := x.(type) {
	case *ast.Ident:
		if b.catalog == nil && strings.HasPrefix(b.schema[n.Name], "BOOLEAN") {
			return func(r *table.RowReader) bool { v, _ := r.Get[bool](n.Name); return v }, nil
		}
	case *ast.ParenExpr:
		return b.Where(ctx, n.X)
	case *ast.Null:
		col, err := b.Expr(ctx, n.X)
		if err != nil {
			return nil, err
		}
		return func(r *table.RowReader) bool { return col.Missing(r) == (n.Op == ast.ISNULL) }, nil
	case *ast.BinaryExpr:
		switch {
		case n.Op == ast.AND || n.Op == ast.OR:
			return b.logical(ctx, n)
		case nativeComparison(n) && b.Source().ColumnCollation(n.X) == 0:
			return b.compareColumn(ctx, n)
		}
	}
	return b.compiledPredicate(ctx, x)
}

// Bind both sides in SQL order, even when a literal short-circuits the scan.
func (b *binder) logical(ctx context.Context, n *ast.BinaryExpr) (record.Predicate, error) {
	left, err := b.Where(ctx, n.X)
	if err != nil {
		return nil, err
	}
	right, err := b.Where(ctx, n.Y)
	if err != nil {
		return nil, err
	}
	if literal, ok := n.X.(*ast.BoolLit); ok {
		if literal.Value == (n.Op == ast.OR) {
			return left, nil
		}
		return right, nil
	}
	if literal, ok := n.Y.(*ast.BoolLit); ok && literal.Value == (n.Op == ast.AND) {
		return left, nil
	}
	if n.Op == ast.AND {
		return func(r *table.RowReader) bool { return left(r) && right(r) }, nil
	}
	return func(r *table.RowReader) bool { return left(r) || right(r) }, nil
}

// Direct column tests read once per row without boxing numbers or copying text.
func (b *binder) compareColumn(ctx context.Context, n *ast.BinaryExpr) (record.Predicate, error) {
	col, err := b.Expr(ctx, n.X)
	if err != nil {
		return nil, err
	}
	value, err := b.Value(n.Y)
	if err != nil {
		return nil, err
	}
	kind := col.Kind
	switch {
	case n.Op == ast.IS || n.Op == ast.ISNOT:
		// nativeComparison only accepts a literal NULL for these operators.
		return func(r *table.RowReader) bool { return col.Missing(r) == (n.Op == ast.IS) }, nil
	case value == nil:
		return func(*table.RowReader) bool { return false }, nil
	case kind == kindJSON:
		kind = "blob"
		value, err = jsonTarget(col.Name, value)
		if err != nil {
			return nil, err
		}
	}
	target, err := expr.Constant(value)
	if err != nil || !expr.Compatible(kind, target.Kind) {
		return nil, fmt.Errorf("incompatible comparison for %q", col.Name)
	}
	if text, ok := value.(string); ok && b.catalog == nil {
		return b.textFilter(col.Name, n.Op, text), nil
	}
	return columnFilter(col, n.Op, value), nil
}

// Compare documents in the same key order used by stored JSON cells.
func jsonTarget(name string, value any) ([]byte, error) {
	var raw []byte
	switch v := value.(type) {
	case string:
		raw = []byte(v)
	case []byte:
		raw = v
	default:
		return nil, fmt.Errorf("incompatible comparison for %q", name)
	}
	data, err := jsontext.AppendFormat(nil, raw, jsontext.ReorderRawObjects(true))
	if err != nil {
		return nil, fmt.Errorf("invalid JSON for %q: %w", name, table.ErrInvalidValue)
	}
	return data, nil
}

func (b *binder) textFilter(name string, op ast.Token, text string) record.Predicate {
	if (op == ast.EQ || op == ast.NE) && strings.HasPrefix(b.schema[name], "TEXT CHECK") {
		return func(r *table.RowReader) bool {
			same, ok := r.TextEqual(name, text)
			return ok && same == (op == ast.EQ)
		}
	}
	return func(r *table.RowReader) bool {
		v, ok := record.Text(r, name)
		return ok && expr.Compare(op, v, text)
	}
}

func columnFilter(col record.Expression, op ast.Token, value any) record.Predicate {
	switch x := value.(type) {
	case int64:
		switch {
		case col.Integer != nil:
			return func(r *table.RowReader) bool { v, ok := col.Integer(r); return ok && expr.Compare(op, v, x) }
		case col.Number != nil:
			return func(r *table.RowReader) bool {
				v, ok := col.Number(r)
				return ok && expr.Compare(op, -expr.CompareReal(x, v), 0)
			}
		}
	case float64:
		switch {
		case col.Number != nil:
			return func(r *table.RowReader) bool { v, ok := col.Number(r); return ok && expr.Compare(op, v, x) }
		case col.Integer != nil:
			return func(r *table.RowReader) bool {
				v, ok := col.Integer(r)
				return ok && expr.Compare(op, expr.CompareReal(v, x), 0)
			}
		}
	}
	return func(r *table.RowReader) bool { return expr.Match(op, col.Value(r), value) }
}

func (b *binder) bound(x ast.Expr, fallback int) (int, error) {
	if x == nil {
		return fallback, nil
	}
	v, err := b.Value(x)
	if err != nil {
		return 0, err
	}
	if i, ok := v.(int64); ok && i >= 0 && i <= math.MaxInt {
		return int(i), nil
	}
	f, ok := v.(float64)
	if !ok || f < 0 || int(f) < 0 || float64(int(f)) != f {
		return 0, fmt.Errorf("expected nonnegative integer limit or offset")
	}
	return int(f), nil
}

// Decide before binding: trying a native plan first could consume parameters
// twice or invoke an embedder twice.
func nativeComparison(n *ast.BinaryExpr) bool {
	switch n.Op {
	case ast.EQ, ast.NE, ast.LT, ast.LE, ast.GT, ast.GE:
		if !plan.IsValue(n.Y) {
			return false
		}
	case ast.IS, ast.ISNOT:
		if _, ok := n.Y.(*ast.NullLit); !ok {
			return false
		}
	default:
		return false
	}
	switch left := n.X.(type) {
	case *ast.Ident:
		return true
	case *ast.Call:
		return strings.EqualFold(left.Name.Name, "cosine_distance")
	}
	return false
}

func (b *binder) compiled(ctx context.Context, x ast.Expr) (record.Expression, error) {
	if b.execution == nil {
		return b.compile(ctx, x, nil, false)
	}
	if c, ok := b.execution.entries[x]; ok && c.matches(b) {
		b.args = b.args[len(c.args):]
		return c.field, nil
	}
	// Bind long IN lists once so parameter values also get a hash lookup.
	// Other expressions prefer reusable slots, with literal specialization
	// for patterns and coercions that require constants.
	dynamic := true
	if n, ok := x.(*ast.BinaryExpr); ok && (n.Op == ast.IN || n.Op == ast.NOTIN) {
		if list, ok := n.Y.(*ast.ExprList); ok && len(list.Exprs) >= 8 {
			dynamic = false
		}
	}
	args := b.args
	c := cachedExpr{retry: dynamic}
	field, err := b.compile(ctx, x, &c, dynamic)
	if err != nil && len(c.args) > 0 && c.retry {
		b.args = args // Retry the same placeholders as literals.
		c = cachedExpr{}
		field, err = b.compile(ctx, x, &c, false)
	}
	if err == nil && c.field.Kind != "" {
		b.execution.entries[x] = c
	}
	return field, err
}

// A scalar leaf needs no runner or row reference. Cached parameters
// share the same type checks and lifetime as slots in larger expressions.
func (b *binder) scalar(x ast.Expr, cache *cachedExpr) (record.Expression, error) {
	v, err := b.Value(x)
	if err != nil {
		return record.Expression{}, err
	}
	in, err := expr.Constant(v)
	if err != nil {
		return record.Expression{}, err
	}
	if _, bound := x.(*ast.BindExpr); bound && cache != nil {
		if slot := cache.bind(b.execution, v, true); slot != nil {
			cache.field = record.Expression{Kind: in.Kind, Read: func(*table.RowReader) any { return slot.value }}
			return cache.field, nil
		}
		cache = nil
	}
	f := record.Expression{Kind: in.Kind, Read: func(*table.RowReader) any { return v }}
	if cache != nil {
		cache.field = f
	}
	return f, nil
}

func (b *binder) compile(ctx context.Context, x ast.Expr, cache *cachedExpr, dynamic bool) (record.Expression, error) {
	if plan.IsValue(x) {
		return b.scalar(x, cache)
	}
	program, err := expr.Compile(x, func(leaf ast.Expr) (expr.Input, error) {
		if stamp, ok := leaf.(*ast.TimestampLit); ok {
			cache = nil
			return b.Timestamp(stamp)
		}
		if _, ok := leaf.(*ast.BindExpr); ok {
			v, err := b.Value(leaf)
			if err != nil {
				return expr.Input{}, err
			}
			slot := cache.bind(b.execution, v, dynamic)
			if slot == nil {
				cache = nil
				return expr.Constant(v)
			}
			if !dynamic {
				return expr.Constant(slot.value)
			}
			switch value := v.(type) {
			case string:
				return expr.Input{Kind: "text", Text: parameterReader[string](slot), Read: func() any { return slot.value }}, nil
			case float64:
				return expr.Input{Kind: "number", Real: parameterReader[float64](slot)}, nil
			case bool:
				return expr.Input{Kind: "boolean", Read: func() any { return slot.value }}, nil
			case int64:
				// Keep integers literal if converting to REAL would lose precision.
				if int64(float64(value)) == value {
					return expr.Input{Kind: "integer", Integer: parameterReader[int64](slot)}, nil
				}
			}
			slot.dynamic = false
			return expr.Constant(v)
		}
		if _, ok := leaf.(*ast.Call); ok {
			if cache != nil {
				cache.retry = false
			}
			cache = nil
		}
		f, err := b.Expr(ctx, leaf)
		if err != nil {
			return expr.Input{}, err
		}
		if f.Number != nil {
			return expr.Input{Kind: f.Kind, Real: func() (float64, bool) { return f.Number(b.current) }}, nil
		}
		if f.Integer != nil {
			return expr.Input{Kind: f.Kind, Integer: func() (int64, bool) { return f.Integer(b.current) }}, nil
		}
		in := expr.Input{Kind: f.Kind, Collation: b.Source().ColumnCollation(leaf), Read: func() any { return f.Read(b.current) }}
		if b.catalog == nil && f.Kind == "json" && f.Name != "" {
			name := f.Name
			in.Document = func() (gjson.Result, bool) { return b.current.Get[gjson.Result](name) }
		}
		if b.catalog == nil && f.Kind == "text" {
			name := f.Name
			in.Text = func() (string, bool) { return record.Text(b.current, name) }
		}
		return in, nil
	})
	if err != nil {
		return record.Expression{}, err
	}

	field := b.compiledReader(program)
	if cache != nil {
		cache.field = field
	}
	return field, nil
}

func (b *binder) compiledReader(program *expr.Program) record.Expression {
	if numeric := program.Numeric(); numeric != nil {
		read := func(row *table.RowReader) (int64, float64, bool) {
			if b.evalErr != nil {
				return 0, 0, false
			}
			b.current = row
			i, f, ok, err := numeric()
			b.current = nil
			if err != nil {
				b.evalErr = fmt.Errorf("evaluate SQL expression: %w", err)
				return 0, 0, false
			}
			return i, f, ok
		}
		if program.Kind == "integer" {
			return record.Expression{Kind: "integer", Integer: func(r *table.RowReader) (int64, bool) { i, _, ok := read(r); return i, ok }}
		}
		return record.Expression{Kind: "number", Number: func(r *table.RowReader) (float64, bool) { _, f, ok := read(r); return f, ok }}
	}
	run := program.Runner()
	return record.Expression{Kind: program.Kind, Read: func(row *table.RowReader) any {
		if b.evalErr != nil {
			return nil
		}
		b.current = row
		v, err := run(nil)
		b.current = nil
		if err != nil {
			b.evalErr = fmt.Errorf("evaluate SQL expression: %w", err)
		}
		return v
	}}
}

func (b *binder) compiledPredicate(ctx context.Context, x ast.Expr) (record.Predicate, error) {
	f, err := b.compiled(ctx, x)
	if err != nil {
		return nil, err
	}
	if f.Kind != "boolean" && f.Kind != "null" && f.Kind != "scalar" {
		return nil, fmt.Errorf("WHERE requires a boolean expression")
	}
	return func(r *table.RowReader) bool { return f.Read(r) == true }, nil
}

func (b *binder) Timestamp(stamp *ast.TimestampLit) (expr.Input, error) {
	if b.now == nil {
		b.now = new(time.Now().UTC())
	}
	switch strings.ToUpper(stamp.Value) {
	case "CURRENT_DATE":
		return expr.Constant(b.now.Format(time.DateOnly))
	case "CURRENT_TIME":
		return expr.Constant(b.now.Format(time.TimeOnly))
	default:
		return expr.Constant(*b.now)
	}
}
