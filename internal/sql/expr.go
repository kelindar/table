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
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

// Bind arguments in SQL text order, before entering any scan or write callback.
type binder struct {
	params        map[int]driver.NamedValue
	options       *Options
	validate      bool
	shareDistance bool
	distance      *distanceInput
	meter         *limit.Meter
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

func (b *binder) Value(x ast.Expr) (any, error) {
	if n, ok := x.(*ast.BindExpr); ok {
		if b.params != nil {
			a, ok := b.params[n.NamePos.Offset]
			if !ok {
				return nil, Failure("parameter", fmt.Errorf("missing parameter"))
			}
			b.args = []driver.NamedValue{a}
		}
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

func read[T any](name, kind string) record.Expression {
	return record.Expression{Name: name, Kind: kind, Read: func(r *table.RowReader) any {
		v, ok := r.Get[T](name)
		if !ok {
			return nil
		}
		return v
	}}
}

func (b *binder) field(name string) (record.Expression, error) {
	if b.catalog != nil {
		return b.catalog.field(name, b.schema[name])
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
		return record.Direction{}.Compare(record.ScalarValue(a), record.ScalarValue(b))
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

func (b *binder) Where(ctx context.Context, x ast.Expr) (record.Predicate, error) {
	if col, ok := x.(*ast.Ident); b.catalog == nil && ok && strings.HasPrefix(b.schema[col.Name], "BOOLEAN") {
		return func(r *table.RowReader) bool { v, _ := r.Get[bool](col.Name); return v }, nil
	}
	if paren, ok := x.(*ast.ParenExpr); ok {
		return b.Where(ctx, paren.X)
	}
	if test, ok := x.(*ast.Null); ok {
		col, err := b.Expr(ctx, test.X)
		if err != nil {
			return nil, err
		}
		return func(r *table.RowReader) bool { return col.Missing(r) == (test.Op == ast.ISNULL) }, nil
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return b.compiledPredicate(ctx, x)
	}
	if n.Op == ast.AND || n.Op == ast.OR {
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
	if !nativeComparison(n) {
		return b.compiledPredicate(ctx, n)
	}
	col, err := b.Expr(ctx, n.X)
	if err != nil {
		return nil, err
	}
	value, err := b.Value(n.Y)
	if err != nil {
		return nil, err
	}
	if value == nil && (n.Op == ast.IS || n.Op == ast.ISNOT) {
		return func(r *table.RowReader) bool { return col.Missing(r) == (n.Op == ast.IS) }, nil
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
	switch col.Kind {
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
				return nil, fmt.Errorf("invalid JSON for %q: %w", col.Name, table.ErrInvalidValue)
			}
			valid = true
		}
	}
	if !valid {
		return nil, fmt.Errorf("incompatible comparison for %q", col.Name)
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
	if col.Kind == "text" && col.Name != "" && col.Name != "_id" && b.catalog == nil {
		target := value.(string)
		if (n.Op == ast.EQ || n.Op == ast.NE) && strings.HasPrefix(b.schema[col.Name], "TEXT CHECK") {
			return func(r *table.RowReader) bool {
				same, ok := r.TextEqual(col.Name, target)
				return ok && same == (n.Op == ast.EQ)
			}, nil
		}
		return func(r *table.RowReader) bool {
			s, ok := r.BorrowText(col.Name)
			return ok && test(strings.Compare(s, target))
		}, nil
	}
	if col.Number != nil {
		if target, ok := value.(int64); ok {
			return func(r *table.RowReader) bool { v, ok := col.Number(r); return ok && test(-expr.CompareReal(target, v)) }, nil
		}
		target := value.(float64)
		return func(r *table.RowReader) bool {
			v, ok := col.Number(r)
			return ok && test(cmp.Compare(v, target))
		}, nil
	}
	if col.Integer != nil {
		if target, ok := value.(float64); ok {
			return func(r *table.RowReader) bool { v, ok := col.Integer(r); return ok && test(expr.CompareReal(v, target)) }, nil
		}
		target := value.(int64)
		return func(r *table.RowReader) bool { v, ok := col.Integer(r); return ok && test(cmp.Compare(v, target)) }, nil
	}
	return func(r *table.RowReader) bool {
		v := col.Value(r)
		return v != nil && test(compare(v, value))
	}, nil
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
	return plan.IsValue(n.Y)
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
	c := cachedExpr{retry: dynamic}
	field, err := b.compile(ctx, x, &c, dynamic)
	if err != nil && len(c.args) > 0 && c.retry {
		c = cachedExpr{}
		field, err = b.compile(ctx, x, &c, false)
	}
	if err == nil && c.field.Kind != "" {
		b.execution.entries[x] = c
	}
	return field, err
}

func (b *binder) compile(ctx context.Context, x ast.Expr, cache *cachedExpr, dynamic bool) (record.Expression, error) {
	// Only the compiled path needs a resolver that escapes to the heap.
	local := *b
	var current *table.RowReader
	program, err := expr.Compile(x, func(leaf ast.Expr) (expr.Input, error) {
		if stamp, ok := leaf.(*ast.TimestampLit); ok {
			cache = nil
			return local.Timestamp(stamp)
		}
		if _, ok := leaf.(*ast.BindExpr); ok {
			v, err := local.Value(leaf)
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
					// A specialized pattern lives with the pooled runner. Bound
					// the retained input and detach substrings from caller storage.
					if text := v.(string); len(text) <= 4096 && len(cache.args) < 8 {
						v = strings.Clone(text)
						slot.value = v
						cache.args = append(cache.args, slot)
					} else {
						cache = nil
					}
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
		f, err := local.Expr(ctx, leaf)
		if err != nil {
			return expr.Input{}, err
		}
		if f.Number != nil {
			return expr.Input{Kind: f.Kind, Real: func() (float64, bool) { return f.Number(current) }}, nil
		}
		if f.Integer != nil {
			return expr.Input{Kind: f.Kind, Integer: func() (int64, bool) { return f.Integer(current) }}, nil
		}
		in := expr.Input{Kind: f.Kind, Read: func() any { return f.Read(current) }}
		if local.catalog == nil && f.Kind == "json" && f.Name != "" {
			name := f.Name
			in.Document = func() (gjson.Result, bool) { return current.Get[gjson.Result](name) }
		}
		if local.catalog == nil && f.Kind == "text" {
			name := f.Name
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
		return record.Expression{}, err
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

func compiledReader(program *expr.Program, current **table.RowReader, failure *error) record.Expression {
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
			return record.Expression{Kind: "integer", Integer: func(r *table.RowReader) (int64, bool) { i, _, ok := read(r); return i, ok }}
		}
		return record.Expression{Kind: "number", Number: func(r *table.RowReader) (float64, bool) { _, f, ok := read(r); return f, ok }}
	}
	run := program.Runner()
	return record.Expression{Kind: program.Kind, Read: func(row *table.RowReader) any {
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
