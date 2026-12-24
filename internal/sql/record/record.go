package record

import (
	"cmp"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/simd"
	ast "github.com/rqlite/sql"
)

type Expression struct {
	Name, Kind string
	Read       func(*table.RowReader) any
	Number     func(*table.RowReader) (float64, bool)
	Integer    func(*table.RowReader) (int64, bool)
}

// Box numbers only when returning a result to database/sql.
func (f Expression) Value(row *table.RowReader) any {
	if f.Integer != nil {
		v, ok := f.Integer(row)
		if !ok {
			return nil
		}
		return v
	}
	if f.Number == nil {
		return f.Read(row)
	}
	v, ok := f.Number(row)
	if !ok {
		return nil
	}
	return v
}

func (f Expression) Missing(r *table.RowReader) bool {
	if f.Number != nil {
		_, ok := f.Number(r)
		return !ok
	}
	if f.Integer != nil {
		_, ok := f.Integer(r)
		return !ok
	}
	if f.Kind == "vector" && f.Name != "" {
		_, ok := r.Get[simd.Packed](f.Name)
		return !ok
	}
	return f.Read(r) == nil
}

// Each slot has a fixed SQL type. Keep numbers unboxed and use comparable
// keys so NULLs group together and an empty string stays distinct from NULL.
type Value struct {
	Int   int64
	Real  float64
	Text  string
	Valid bool
	Tag   byte
}

func ReadValue(f Expression, r *table.RowReader) Value {
	switch {
	case f.Number != nil:
		n, ok := f.Number(r)
		return Value{Real: n, Valid: ok}
	case f.Integer != nil:
		n, ok := f.Integer(r)
		return Value{Int: n, Valid: ok}
	case f.Kind == "text" && f.Name != "" && f.Name != "_id":
		s, ok := r.Get[string](f.Name)
		return Value{Text: s, Valid: ok}
	}
	return ScalarValue(f.Read(r))
}

const (
	IntegerTag byte = iota + 1
	RealTag
	BooleanTag
	TextTag
	DateTag
	BlobTag
	VectorTag
)

func ScalarValue(x any) Value {
	v := Value{Valid: true}
	switch x := x.(type) {
	case nil:
		return Value{}
	case int64:
		v.Tag = IntegerTag
		v.Int = x
	case float64:
		v.Tag = RealTag
		v.Real = x
	case bool:
		v.Tag = BooleanTag
		if x {
			v.Int = 1
		}
	case time.Time:
		v.Tag = DateTag
		v.Int = x.UnixNano()
	case string:
		v.Tag = TextTag
		v.Text = x
	case []byte:
		v.Tag = BlobTag
		v.Text = string(x)
	case []float32:
		v.Tag = VectorTag
		buf := make([]byte, 0, len(x)*4)
		for _, n := range x {
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(n))
		}
		v.Text = string(buf)
	}
	return v
}

func (v Value) Result(kind string) any {
	if !v.Valid {
		return nil
	}
	if kind == "scalar" {
		kind = [...]string{"null", "integer", "number", "boolean", "text", "date", "blob", "vector"}[v.Tag]
	}
	switch kind {
	case "integer":
		return v.Int
	case "number":
		return v.Real
	case "boolean":
		return v.Int != 0
	case "date":
		return time.Unix(0, v.Int).UTC()
	case "text":
		return v.Text
	case "blob", "json":
		return []byte(v.Text)
	case "vector":
		vec := make([]float32, len(v.Text)/4)
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32([]byte(v.Text[i*4 : i*4+4])))
		}
		return vec
	}
	return nil
}

// Append common scalar cells directly into the group's growing buffer.
func (v Value) AppendJSON(dst []byte, kind string) ([]byte, error) {
	if !v.Valid {
		return append(dst, "null"...), nil
	}
	switch kind {
	case "text":
		return jsontext.AppendQuote(dst, v.Text)
	case "integer":
		return strconv.AppendInt(dst, v.Int, 10), nil
	case "number":
		return strconv.AppendFloat(dst, v.Real, 'g', -1, 64), nil
	case "boolean":
		return strconv.AppendBool(dst, v.Int != 0), nil
	case "json":
		return append(dst, v.Text...), nil
	}
	data, err := json.Marshal(v.Result(kind))
	return append(dst, data...), err
}

func (out *Result) AppendRow(row *table.RowReader, fields []Expression) {
	out.Values = slices.Grow(out.Values, len(fields))
	for _, f := range fields {
		out.Values = append(out.Values, f.Value(row))
	}
}

// Direction applies only to non-NULL values. An explicit NULLS clause
// overrides the default independently for every ORDER BY term.
type Direction struct {
	Desc, NullsLast, NoCase bool
}

func Ordering(term *ast.OrderingTerm) Direction {
	desc := term.Desc.IsValid()
	return Direction{Desc: desc, NullsLast: term.NullsLast.IsValid() || desc && !term.NullsFirst.IsValid()}
}

// missing compares a pair with at least one NULL.
func (d Direction) Missing(aValid, bValid bool) int {
	if aValid == bValid {
		return 0
	}
	if aValid == d.NullsLast {
		return -1
	}
	return 1
}

func (d Direction) Compare(a, b Value) int {
	if !a.Valid || !b.Valid {
		return d.Missing(a.Valid, b.Valid)
	}
	// JSON scalar expressions can mix types within one column.
	var c int
	switch {
	case a.Tag == IntegerTag && b.Tag == RealTag:
		c = expr.CompareReal(a.Int, b.Real)
	case b.Tag == IntegerTag && a.Tag == RealTag:
		c = -expr.CompareReal(b.Int, a.Real)
	default:
		c = cmp.Or(cmp.Compare(a.Tag, b.Tag), cmp.Compare(a.Real, b.Real), cmp.Compare(a.Int, b.Int))
		if c == 0 {
			if d.NoCase {
				c = strings.Compare(strings.ToLower(a.Text), strings.ToLower(b.Text))
			} else {
				c = strings.Compare(a.Text, b.Text)
			}
		}
	}
	if d.Desc {
		return -c
	}
	return c
}

type SortField struct {
	Expression
	Direction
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

type Predicate func(*table.RowReader) bool

func Position(x ast.Expr, width int) (int, error) {
	if unary, ok := x.(*ast.UnaryExpr); ok {
		if _, literal := unary.X.(*ast.NumberLit); literal {
			switch unary.Op {
			case ast.PLUS:
				x = unary.X
			case ast.MINUS:
				return -1, fmt.Errorf("negative column position")
			}
		}
	}
	n, ok := x.(*ast.NumberLit)
	if !ok || strings.ContainsAny(n.Value, ".eE") {
		return -1, nil
	}
	v, err := strconv.Atoi(n.Value)
	if err != nil || v < 1 || v > width {
		return -1, fmt.Errorf("column position %s outside 1..%d", n.Value, width)
	}
	return v - 1, nil
}

func SortExpr(x ast.Expr) (ast.Expr, bool, error) {
	if c, ok := x.(*ast.CollateExpr); ok {
		switch strings.ToLower(c.Collation.Name.Name) {
		case "nocase":
			return c.X, true, nil
		case "binary":
			return c.X, false, nil
		default:
			return nil, false, fmt.Errorf("unsupported collation %q", c.Collation.Name.Name)
		}
	}
	return x, false, nil
}
