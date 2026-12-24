package sql

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/cosine"
	ast "github.com/rqlite/sql"
)

// Bind arguments in SQL text order, before entering any scan or write callback.
type binder struct {
	store  *table.Store
	schema table.Schema
	args   []any
}

func (b *binder) done() error {
	if len(b.args) > 0 {
		return fmt.Errorf("too many SQL arguments")
	}
	return nil
}

// Preserve the full int64 range until the destination type is known.
func numberLiteral(lit string) (any, error) {
	if strings.ContainsAny(lit, ".eE") {
		return strconv.ParseFloat(lit, 64)
	}
	return strconv.ParseInt(lit, 10, 64)
}

func (b *binder) value(x ast.Expr) (any, error) {
	switch n := x.(type) {
	case *ast.BoolLit:
		return n.Value, nil
	case *ast.BlobLit:
		return hex.DecodeString(n.Value)
	case *ast.StringLit:
		return n.Value, nil
	case *ast.NullLit:
		return nil, nil
	case *ast.NumberLit:
		return numberLiteral(n.Value)
	case *ast.UnaryExpr:
		if lit, ok := n.X.(*ast.NumberLit); ok && (n.Op == ast.MINUS || n.Op == ast.PLUS) {
			return numberLiteral(n.Op.String() + lit.Value)
		}
	case *ast.BindExpr:
		if n.Name != "?" || len(b.args) == 0 {
			return nil, fmt.Errorf("expected argument for positional ? placeholder")
		}
		v := b.args[0]
		b.args = b.args[1:]
		if a, ok := v.(float64); ok && (math.IsNaN(a) || math.IsInf(a, 0)) {
			return nil, table.ErrInvalidValue
		}
		return v, nil
	}
	return nil, fmt.Errorf("expected literal or ?")
}

type expression struct {
	name, kind string
	read       func(*table.RowReader) any
	number     func(*table.RowReader) (float64, bool)
}

// Box numbers only when returning a result to database/sql.
func (f expression) value(row *table.RowReader) any {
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
	if f.kind == "vector" {
		_, ok := r.Get[[]float32](f.name)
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
	typ, _, _ := strings.Cut(b.schema[name], " CHECK (")
	switch {
	case name == "_id":
		return expression{name: name, kind: "text", read: func(r *table.RowReader) any { return r.ID() }}, nil
	case typ == "TEXT":
		return read[string](name, "text"), nil
	case typ == "INTEGER":
		return read[int64](name, "integer"), nil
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
	return expression{}, fmt.Errorf("unknown column %q", name)
}

func (b *binder) expr(ctx context.Context, x ast.Expr) (expression, error) {
	switch n := x.(type) {
	case *ast.Ident:
		return b.field(n.Name)
	case *ast.Call:
		if !strings.EqualFold(n.Name.Name, "cosine_distance") || len(n.Args) != 2 || n.Filter != nil || n.Over != nil || n.Distinct.IsValid() || n.Schema != nil {
			return expression{}, fmt.Errorf("unsupported function %q", n.Name.Name)
		}
		col, ok := n.Args[0].(*ast.Ident)
		if !ok || !strings.HasPrefix(b.schema[col.Name], "VECTOR") {
			return expression{}, fmt.Errorf("expected vector column")
		}
		arg, err := b.value(n.Args[1])
		if err != nil {
			return expression{}, err
		}
		v, _ := arg.([]float32)
		if text, ok := arg.(string); ok {
			v, err = b.store.EmbedText(ctx, text)
			if err != nil {
				return expression{}, err
			}
		}
		_, size, _ := strings.Cut(b.schema[col.Name], "(")
		q, valid := cosine.New(v)
		if !valid || size != strconv.Itoa(len(v))+")" {
			return expression{}, fmt.Errorf("cosine_distance: %w", table.ErrInvalidValue)
		}
		return expression{name: "cosine_distance", kind: "number", number: func(row *table.RowReader) (float64, bool) {
			vec, _ := row.Get[[]float32](col.Name)
			return q.Distance(vec)
		}}, nil
	}
	return expression{}, fmt.Errorf("expected column or cosine_distance")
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
		return nil, fmt.Errorf("expected comparison")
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
				return nil, table.ErrInvalidValue
			}
			value = float64(i)
		}
		_, valid = value.(float64)
	case "integer":
		_, valid = value.(int64)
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
		target := value.(float64)
		return func(r *table.RowReader) bool {
			v, ok := col.number(r)
			return ok && test(cmp.Compare(v, target))
		}, nil
	}
	return func(r *table.RowReader) bool {
		v := col.read(r)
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
