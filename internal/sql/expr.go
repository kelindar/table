package sql

import (
	"bytes"
	"cmp"
	"context"
	"database/sql/driver"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/simd"
	ast "github.com/rqlite/sql"
)

// Bind arguments in SQL text order, before entering any scan or write callback.
type binder struct {
	shareDistance bool
	distance      *distanceInput
	meter         *meter
	selection     *scan
	catalog       *catalog
	execution     *execution
	store         *table.Store
	schema        table.Schema
	args          []driver.NamedValue
	evalErr       *error
	buffer        bool
	now           time.Time
}

func (b *binder) err() error {
	if b.evalErr != nil {
		return *b.evalErr
	}
	return nil
}

func (b *binder) done() error {
	if len(b.args) > 0 {
		return Failure("parameter", fmt.Errorf("too many SQL arguments"))
	}
	return nil
}

func (b *binder) value(x ast.Expr) (any, error) {
	if n, ok := x.(*ast.BindExpr); ok {
		if n.Name != "?" || len(b.args) == 0 {
			return nil, Failure("parameter", fmt.Errorf("expected argument for positional ? placeholder"))
		}
		v := b.args[0].Value
		if raw, ok := v.([]byte); ok {
			v = slices.Clone(raw)
		}
		b.args = b.args[1:]
		if a, ok := v.(float64); ok && (math.IsNaN(a) || math.IsInf(a, 0)) {
			return nil, table.ErrInvalidValue
		}
		return v, nil
	}
	return expr.Literal(x)
}

type expression struct {
	name, kind string
	read       func(*table.RowReader) any
	number     func(*table.RowReader) (float64, bool)
	integer    func(*table.RowReader) (int64, bool)
}

// Box numbers only when returning a result to database/sql.
func (f expression) value(row *table.RowReader) any {
	if f.integer != nil {
		v, ok := f.integer(row)
		if !ok {
			return nil
		}
		return v
	}
	if f.number == nil {
		return f.read(row)
	}
	v, ok := f.number(row)
	if !ok {
		return nil
	}
	return v
}

func (f expression) missing(r *table.RowReader) bool {
	if f.number != nil {
		_, ok := f.number(r)
		return !ok
	}
	if f.integer != nil {
		_, ok := f.integer(r)
		return !ok
	}
	if f.kind == "vector" && f.name != "" {
		_, ok := r.Get[simd.Packed](f.name)
		return !ok
	}
	return f.read(r) == nil
}

func read[T any](name, kind string) expression {
	return expression{name: name, kind: kind, read: func(r *table.RowReader) any {
		v, ok := r.Get[T](name)
		if !ok {
			return nil
		}
		return v
	}}
}

func (b *binder) field(name string) (expression, error) {
	if b.catalog != nil {
		return b.catalog.field(name, b.schema[name])
	}
	typ, _, _ := strings.Cut(b.schema[name], " CHECK (")
	switch {
	case name == "_id" && b.schema != nil:
		return expression{name: name, kind: "text", read: func(r *table.RowReader) any { return r.ID() }}, nil
	case typ == "TEXT":
		return read[string](name, "text"), nil
	case typ == "INTEGER":
		return expression{name: name, kind: "integer", integer: func(r *table.RowReader) (int64, bool) { return r.Get[int64](name) }}, nil
	case typ == "BOOLEAN":
		return read[bool](name, "boolean"), nil
	case typ == "BLOB":
		return read[[]byte](name, "blob"), nil
	case typ == "JSON":
		return read[[]byte](name, "json"), nil
	case typ == "REAL":
		return expression{name: name, kind: "number", number: func(r *table.RowReader) (float64, bool) { return r.Get[float64](name) }}, nil
	case typ == "DATETIME":
		return read[time.Time](name, "date"), nil
	case strings.HasPrefix(typ, "VECTOR"):
		return expression{name: name, kind: "vector", read: func(r *table.RowReader) any {
			v, ok := r.Get[[]float32](name)
			if !ok {
				return nil
			}
			return slices.Clone(v)
		}}, nil
	}
	return expression{}, Failure("column", fmt.Errorf("unknown column %q%s", name, expr.Suggest(name, slices.Sorted(maps.Keys(b.schema)))))
}

func (b *binder) expr(ctx context.Context, x ast.Expr) (expression, error) {
	switch n := x.(type) {
	case *ast.Ident:
		return b.field(n.Name)
	case *ast.Call:
		if !expr.VectorFunction(n.Name.Name) {
			break
		}
		name := strings.ToLower(n.Name.Name)
		unary := strings.HasPrefix(name, "vector_")
		if unary && len(n.Args) != 1 || !unary && len(n.Args) != 2 {
			return expression{}, fmt.Errorf("invalid arguments to %s", name)
		}
		if n.Filter != nil || n.Over != nil || n.Distinct.IsValid() || n.Schema != nil || n.All.IsValid() || n.Star.IsValid() {
			return expression{}, fmt.Errorf("unsupported function %q", n.Name.Name)
		}
		col, ok := n.Args[0].(*ast.Ident)
		if !ok || !strings.HasPrefix(b.schema[col.Name], "VECTOR") {
			return expression{}, fmt.Errorf("expected vector column")
		}
		if unary {
			return vectorUnary(name, col.Name), nil
		}
		arg, err := b.value(n.Args[1])
		if err != nil {
			return expression{}, err
		}
		if previous := b.distance; name == "cosine_distance" && previous != nil && previous.column == col.Name && previous.equal(arg) {
			previous.reader.shared = true
			return previous.reader.field(), nil
		}
		v, _ := arg.([]float32)
		if text, ok := arg.(string); ok {
			v, err = b.store.EmbedText(ctx, text)
			if err != nil {
				return expression{}, err
			}
		}
		_, size, _ := strings.Cut(b.schema[col.Name], "(")
		if size != strconv.Itoa(len(v))+")" {
			return expression{}, fmt.Errorf("%s: %w", name, table.ErrInvalidValue)
		}
		if name == "dot_product" || name == "l2_distance" {
			if norm := simd.Norm(v); math.IsInf(norm, 0) || math.IsNaN(norm) {
				return expression{}, table.ErrInvalidValue
			}
			metric := simd.Dot
			if name == "l2_distance" {
				metric = simd.L2
			}
			query := slices.Clone(v)
			return expression{kind: "number", number: func(r *table.RowReader) (float64, bool) {
				x, ok := r.Get[[]float32](col.Name)
				if !ok {
					return 0, false
				}
				return metric(x, query), true
			}}, nil
		}
		q, valid := simd.NewCosine(v)
		if !valid {
			return expression{}, fmt.Errorf("%s: %w", name, table.ErrInvalidValue)
		}
		if name == "cosine_similarity" {
			return expression{kind: "number", number: func(r *table.RowReader) (float64, bool) {
				d, ok := readDistance(r, col.Name, q)
				if !ok {
					return 0, false
				}
				return 1 - d, true
			}}, nil
		}
		if !b.shareDistance {
			return expression{name: "cosine_distance", kind: "number", number: func(r *table.RowReader) (float64, bool) { return readDistance(r, col.Name, q) }}, nil
		}
		reader := &distanceReader{column: col.Name, query: q}
		b.distance = &distanceInput{col.Name, arg, reader}
		return reader.field(), nil
	}
	return b.compiled(ctx, x)
}

func vectorUnary(name, column string) expression {
	switch name {
	case "vector_dimensions":
		return expression{kind: "integer", integer: func(r *table.RowReader) (int64, bool) {
			p, ok := r.Get[simd.Packed](column)
			if !ok {
				return 0, false
			}
			if p.Width == 8 {
				return int64(len(p.Data) - 4), true
			}
			return int64(len(p.Data) * 8 / p.Width), true
		}}
	case "vector_norm":
		return expression{kind: "number", number: func(r *table.RowReader) (float64, bool) {
			v, ok := r.Get[[]float32](column)
			if !ok {
				return 0, false
			}
			return simd.Norm(v), true
		}}
	default:
		return expression{kind: "vector", read: func(r *table.RowReader) any {
			v, ok := r.Get[[]float32](column)
			if !ok {
				return nil
			}
			norm := simd.Norm(v)
			if norm == 0 {
				return nil
			}
			out := make([]float32, len(v))
			for i, x := range v {
				out[i] = float32(float64(x) / norm)
			}
			return out
		}}
	}
}

// compare orders NULL first. Binding guarantees matching scalar types.
func compare(a, b any) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if reflect.TypeOf(a) != reflect.TypeOf(b) {
		return direction{}.compare(scalarValue(a), scalarValue(b))
	}
	switch v := a.(type) {
	case string:
		return strings.Compare(v, b.(string))
	case int64:
		return cmp.Compare(v, b.(int64))
	case bool:
		if v == b.(bool) {
			return 0
		}
		if v {
			return 1
		}
		return -1
	case []byte:
		return bytes.Compare(v, b.([]byte))
	case float64:
		return cmp.Compare(v, b.(float64))
	case time.Time:
		return v.Compare(b.(time.Time))
	}
	panic("non-scalar comparison")
}

type predicate func(*table.RowReader) bool

func (b *binder) where(ctx context.Context, x ast.Expr) (predicate, error) {
	if col, ok := x.(*ast.Ident); ok && strings.HasPrefix(b.schema[col.Name], "BOOLEAN") {
		return func(r *table.RowReader) bool { v, _ := r.Get[bool](col.Name); return v }, nil
	}
	if paren, ok := x.(*ast.ParenExpr); ok {
		return b.where(ctx, paren.X)
	}
	if test, ok := x.(*ast.Null); ok {
		col, err := b.expr(ctx, test.X)
		if err != nil {
			return nil, err
		}
		return func(r *table.RowReader) bool { return col.missing(r) == (test.Op == ast.ISNULL) }, nil
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return b.compiledPredicate(ctx, x)
	}
	if n.Op == ast.AND || n.Op == ast.OR {
		left, err := b.where(ctx, n.X)
		if err != nil {
			return nil, err
		}
		right, err := b.where(ctx, n.Y)
		if err != nil {
			return nil, err
		}
		if n.Op == ast.AND {
			return func(r *table.RowReader) bool { return left(r) && right(r) }, nil
		}
		return func(r *table.RowReader) bool { return left(r) || right(r) }, nil
	}
	if !nativeComparison(n) {
		return b.compiledPredicate(ctx, n)
	}
	col, err := b.expr(ctx, n.X)
	if err != nil {
		return nil, err
	}
	value, err := b.value(n.Y)
	if err != nil {
		return nil, err
	}
	if value == nil && (n.Op == ast.IS || n.Op == ast.ISNOT) {
		return func(r *table.RowReader) bool { return col.missing(r) == (n.Op == ast.IS) }, nil
	}
	switch n.Op {
	case ast.EQ, ast.NE, ast.GT, ast.GE, ast.LT, ast.LE:
	default:
		return nil, fmt.Errorf("unsupported comparison %s", n.Op)
	}
	if value == nil {
		return func(*table.RowReader) bool { return false }, nil
	}
	var valid bool
	switch col.kind {
	case "text":
		_, valid = value.(string)
	case "date":
		_, valid = value.(time.Time)
	case "number":
		if i, ok := value.(int64); ok {
			if int64(float64(i)) != i {
				valid = true
				break
			}
			value = float64(i)
		}
		_, valid = value.(float64)
	case "integer":
		switch value.(type) {
		case int64, float64:
			valid = true
		}
	case "boolean":
		_, valid = value.(bool)
	case "blob":
		_, valid = value.([]byte)
	case "json":
		if text, ok := value.(string); ok {
			value = []byte(text)
		}
		if raw, ok := value.([]byte); ok {
			value, err = jsontext.AppendFormat(nil, raw, jsontext.ReorderRawObjects(true))
			if err != nil {
				return nil, fmt.Errorf("invalid JSON for %q: %w", col.name, table.ErrInvalidValue)
			}
			valid = true
		}
	}
	if !valid {
		return nil, fmt.Errorf("incompatible comparison for %q", col.name)
	}
	test := func(c int) bool {
		switch n.Op {
		case ast.EQ:
			return c == 0
		case ast.NE:
			return c != 0
		case ast.GT:
			return c > 0
		case ast.GE:
			return c >= 0
		case ast.LT:
			return c < 0
		default:
			return c <= 0
		}
	}
	if col.number != nil {
		if target, ok := value.(int64); ok {
			return func(r *table.RowReader) bool { v, ok := col.number(r); return ok && test(-expr.CompareReal(target, v)) }, nil
		}
		target := value.(float64)
		return func(r *table.RowReader) bool {
			v, ok := col.number(r)
			return ok && test(cmp.Compare(v, target))
		}, nil
	}
	if col.integer != nil {
		if target, ok := value.(float64); ok {
			return func(r *table.RowReader) bool { v, ok := col.integer(r); return ok && test(expr.CompareReal(v, target)) }, nil
		}
		target := value.(int64)
		return func(r *table.RowReader) bool { v, ok := col.integer(r); return ok && test(cmp.Compare(v, target)) }, nil
	}
	return func(r *table.RowReader) bool {
		v := col.value(r)
		return v != nil && test(compare(v, value))
	}, nil
}

func (b *binder) bound(x ast.Expr, fallback int) (int, error) {
	if x == nil {
		return fallback, nil
	}
	v, err := b.value(x)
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
	case ast.IS, ast.ISNOT:
		if _, ok := n.Y.(*ast.NullLit); !ok {
			return false
		}
	default:
		return false
	}
	switch left := n.X.(type) {
	case *ast.Ident:
	case *ast.Call:
		if !strings.EqualFold(left.Name.Name, "cosine_distance") {
			return false
		}
	default:
		return false
	}
	return isValue(n.Y)
}

func isValue(x ast.Expr) bool {
	switch right := x.(type) {
	case *ast.UnaryExpr:
		_, ok := right.X.(*ast.NumberLit)
		return ok && (right.Op == ast.PLUS || right.Op == ast.MINUS)
	case *ast.NumberLit, *ast.StringLit, *ast.BoolLit, *ast.BlobLit, *ast.NullLit, *ast.BindExpr:
		return true
	}
	return false
}

func (b *binder) compiled(ctx context.Context, x ast.Expr) (expression, error) {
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
	c := cachedExpr{retry: dynamic}
	field, err := b.compile(ctx, x, &c, dynamic)
	if err != nil && len(c.args) > 0 && c.retry {
		c = cachedExpr{}
		field, err = b.compile(ctx, x, &c, false)
	}
	if err == nil && c.field.kind != "" {
		b.execution.entries[x] = c
	}
	return field, err
}

func (b *binder) compile(ctx context.Context, x ast.Expr, cache *cachedExpr, dynamic bool) (expression, error) {
	// Only the compiled path needs a resolver that escapes to the heap.
	local := *b
	var current *table.RowReader
	program, err := expr.Compile(x, func(leaf ast.Expr) (expr.Input, error) {
		if stamp, ok := leaf.(*ast.TimestampLit); ok {
			cache = nil
			return local.timestamp(stamp)
		}
		if _, ok := leaf.(*ast.BindExpr); ok {
			v, err := local.value(leaf)
			if err != nil {
				return expr.Input{}, err
			}
			if cache != nil {
				slot := &parameter{value: v, dynamic: dynamic}
				// A bound integer may be coerced to REAL. Keep non-representable
				// values literal so the compiler can reject a lossy conversion.
				if i, ok := v.(int64); ok && int64(float64(i)) != i {
					slot.dynamic = false
				}
				switch v.(type) {
				case string:
					if dynamic {
						cache.args = append(cache.args, slot)
						local.execution.text = append(local.execution.text, slot)
						return expr.Input{Kind: "text", Text: func() (string, bool) { return slot.value.(string), true }, Read: func() any { return slot.value }}, nil
					}
					cache = nil
				case int64, float64, bool, nil:
					cache.args = append(cache.args, slot)
					if slot.dynamic {
						switch v.(type) {
						case int64:
							return expr.Input{Kind: "integer", Integer: func() (int64, bool) { return slot.value.(int64), true }}, nil
						case float64:
							return expr.Input{Kind: "number", Real: func() (float64, bool) { return slot.value.(float64), true }}, nil
						case bool:
							return expr.Input{Kind: "boolean", Read: func() any { return slot.value }}, nil
						case nil:
							slot.dynamic = false
						}
					}
				default:
					cache = nil
				}
			}
			return expr.Constant(v)
		}
		if _, ok := leaf.(*ast.Call); ok {
			if cache != nil {
				cache.retry = false
			}
			cache = nil
		}
		f, err := local.expr(ctx, leaf)
		if err != nil {
			return expr.Input{}, err
		}
		if f.number != nil {
			return expr.Input{Kind: f.kind, Real: func() (float64, bool) { return f.number(current) }}, nil
		}
		if f.integer != nil {
			return expr.Input{Kind: f.kind, Integer: func() (int64, bool) { return f.integer(current) }}, nil
		}
		in := expr.Input{Kind: f.kind, Read: func() any { return f.read(current) }}
		if local.catalog == nil && f.kind == "text" {
			name := f.name
			in.Text = func() (string, bool) {
				if name == "_id" {
					return current.ID(), true
				}
				return current.BorrowText(name)
			}
		}
		return in, nil
	})
	if err != nil {
		return expression{}, err
	}

	b.args = local.args
	b.now = local.now
	b.distance = local.distance
	if b.evalErr == nil {
		b.evalErr = new(error)
	}
	failure := b.evalErr
	field := compiledReader(program, &current, failure)
	if cache != nil {
		cache.field = field
	}
	return field, nil
}

func compiledReader(program *expr.Program, current **table.RowReader, failure *error) expression {
	if numeric := program.Numeric(); numeric != nil {
		read := func(row *table.RowReader) (int64, float64, bool) {
			if *failure != nil {
				return 0, 0, false
			}
			*current = row
			i, f, ok, err := numeric()
			*current = nil
			if err != nil {
				*failure = fmt.Errorf("evaluate SQL expression: %w", err)
				return 0, 0, false
			}
			return i, f, ok
		}
		if program.Kind == "integer" {
			return expression{kind: "integer", integer: func(r *table.RowReader) (int64, bool) { i, _, ok := read(r); return i, ok }}
		}
		return expression{kind: "number", number: func(r *table.RowReader) (float64, bool) { _, f, ok := read(r); return f, ok }}
	}
	run := program.Runner()
	return expression{kind: program.Kind, read: func(row *table.RowReader) any {
		if *failure != nil {
			return nil
		}
		*current = row
		v, err := run(nil)
		*current = nil
		if err != nil {
			*failure = fmt.Errorf("evaluate SQL expression: %w", err)
		}
		return v
	}}
}

func (b *binder) compiledPredicate(ctx context.Context, x ast.Expr) (predicate, error) {
	f, err := b.compiled(ctx, x)
	if err != nil {
		return nil, err
	}
	if f.kind != "boolean" && f.kind != "null" && f.kind != "scalar" {
		return nil, fmt.Errorf("WHERE requires a boolean expression")
	}
	return func(r *table.RowReader) bool { return f.read(r) == true }, nil
}

func (b *binder) timestamp(stamp *ast.TimestampLit) (expr.Input, error) {
	if b.now.IsZero() {
		b.now = time.Now().UTC()
	}
	switch strings.ToUpper(stamp.Value) {
	case "CURRENT_DATE":
		return expr.Constant(b.now.Format(time.DateOnly))
	case "CURRENT_TIME":
		return expr.Constant(b.now.Format(time.TimeOnly))
	default:
		return expr.Constant(b.now)
	}
}

// Keep the borrowed argument only while binding. A shared distance
// reader owns the query vector and memoizes one row across filter and rank.
type distanceInput struct {
	column string
	arg    any
	reader *distanceReader
}

func (d *distanceInput) equal(arg any) bool {
	switch v := arg.(type) {
	case string:
		return v == d.arg
	case []float32:
		other, ok := d.arg.([]float32)
		return ok && slices.Equal(v, other)
	}
	return false
}

type distanceReader struct {
	column string
	query  simd.Cosine
	shared bool
	id     string
	score  float64
	valid  bool
}

func (d *distanceReader) field() expression {
	return expression{name: "cosine_distance", kind: "number", number: d.read}
}
func (d *distanceReader) read(r *table.RowReader) (float64, bool) {
	if d.shared && d.id == r.ID() {
		return d.score, d.valid
	}
	score, ok := readDistance(r, d.column, d.query)
	if d.shared {
		d.id, d.score, d.valid = r.ID(), score, ok
	}
	return score, ok
}

func readDistance(r *table.RowReader, column string, q simd.Cosine) (float64, bool) {
	vec, ok := r.Get[simd.Packed](column)
	if !ok {
		return 0, false
	}
	return q.DistancePacked(vec)
}
