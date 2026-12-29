package expr

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	sql "github.com/rqlite/sql"
)

// Keep numeric subtrees unboxed until they cross into a function or result
// column. A missing value short-circuits its right operand just like strict.
type scalar struct {
	i     int64
	f     float64
	truth bool
	valid bool
}

type evaluator func(*frame) (scalar, error)

func (v *term) boxed(f *frame) (any, error) {
	s, err := v.eval(f)
	if err != nil || !s.valid {
		return nil, err
	}
	switch v.kind {
	case "integer":
		return s.i, nil
	case "number":
		return s.f, nil
	default:
		return s.truth, nil
	}
}

func number(value any) scalar {
	switch n := value.(type) {
	case int64:
		return scalar{i: n, valid: true}
	case float64:
		return scalar{f: n, valid: true}
	default:
		return scalar{}
	}
}

// Fixed numeric results from functions and CASE can feed the same arithmetic
// as row readers. Keep literals separate so hot comparisons need no extra call.
func (v term) operand() (evaluator, scalar) {
	if v.run == nil {
		return v.eval, number(v.value)
	}
	read := v.run
	return func(f *frame) (scalar, error) {
		n, err := read(f)
		return number(n), err
	}, scalar{}
}

func (x scalar) compare(op sql.Token, y scalar, integer bool) bool {
	if integer {
		return Compare(op, x.i, y.i)
	}
	return Compare(op, x.f, y.f)
}

func (x scalar) order(y scalar, xi, yi bool) int {
	switch {
	case xi && yi:
		return cmp.Compare(x.i, y.i)
	case xi:
		return CompareReal(x.i, y.f)
	case yi:
		return -CompareReal(y.i, x.f)
	default:
		return cmp.Compare(x.f, y.f)
	}
}

// Compare evaluates EQ, NE, LT, LE, GT or GE for ordered SQL values.
func Compare[T int | int64 | float64 | string](op sql.Token, x, y T) bool {
	switch op {
	case sql.EQ:
		return x == y
	case sql.NE:
		return x != y
	case sql.LT:
		return x < y
	case sql.LE:
		return x <= y
	case sql.GT:
		return x > y
	default:
		return x >= y
	}
}

func fuse(op sql.Token, kind string, a, b term, reuse bool) evaluator {
	if !numeric(a.kind) || !numeric(b.kind) {
		return nil
	}
	left, l := a.operand()
	right, r := left, l
	if !reuse {
		right, r = b.operand()
	}
	if left == nil && !l.valid || right == nil && !r.valid {
		return nil
	}
	ai, bi := a.kind == "integer", b.kind == "integer"
	return func(f *frame) (scalar, error) {
		x, y := l, r
		var err error
		if left != nil {
			x, err = left(f)
			if err != nil || !x.valid {
				return scalar{}, err
			}
		}
		if reuse {
			y = x
		} else if right != nil {
			y, err = right(f)
			if err != nil || !y.valid {
				return scalar{}, err
			}
		}
		if kind == "integer" {
			return integer(op, x.i, y.i)
		}
		if kind == "ordering" {
			c := x.order(y, ai, bi)
			return scalar{i: int64(c), valid: true}, nil
		}
		if kind == "boolean" {
			if ai != bi {
				c := x.order(y, ai, bi)
				return scalar{truth: Compare(op, c, 0), valid: true}, nil
			}
			return scalar{truth: x.compare(op, y, ai), valid: true}, nil
		}
		if ai {
			x.f = float64(x.i)
		}
		if bi {
			y.f = float64(y.i)
		}
		return realOp(op, x.f, y.f)
	}
}

// Boxed operands and typed readers use identical arithmetic.
func arithmetic(op sql.Token, x, y any) (any, error) {
	i, xi := x.(int64)
	j, yi := y.(int64)
	if xi && yi && op != sql.SLASH {
		v, err := integer(op, i, j)
		if !v.valid {
			return nil, err
		}
		return v.i, nil
	}
	a, left := real(x)
	b, right := real(y)
	if left != nil || right != nil {
		return nil, fmt.Errorf("%s requires numeric values", op)
	}
	v, err := realOp(op, a, b)
	if !v.valid {
		return nil, err
	}
	return v.f, nil
}

func realOp(op sql.Token, x, y float64) (scalar, error) {
	switch {
	case op == sql.PLUS:
		x += y
	case op == sql.MINUS:
		x -= y
	case op == sql.STAR:
		x *= y
	case op == sql.SLASH && y == 0:
		return scalar{}, nil
	case op == sql.SLASH:
		x /= y
	default:
		return scalar{}, fmt.Errorf("remainder requires integers")
	}
	return scalar{f: x, valid: true}, nil
}

// ExactReal guards the round trip because MaxInt64 rounds up to 2^63,
// which can saturate back to MaxInt64 on some architectures.
func ExactReal(i int64) bool {
	return float64(i) < 1<<63 && int64(float64(i)) == i
}

// ExactInteger reports whether a real has an identical signed integer.
func ExactInteger(f float64) bool {
	return f >= -1<<63 && f < 1<<63 && float64(int64(f)) == f
}

// CompareReal compares an integer with a real without rounding a large integer.
func CompareReal(i int64, f float64) int {
	if f >= 1<<63 {
		return -1
	}
	if f < math.MinInt64 {
		return 1
	}
	if c := cmp.Compare(i, int64(f)); c != 0 {
		return c
	}
	return cmp.Compare(float64(i), f)
}

// A constant range needs only one evaluation of its input. Dynamic and
// NULL bounds keep SQL's three-valued AND semantics.
func between(a, lo, hi term, negate bool) evaluator {
	if a.eval == nil || !numeric(a.kind) {
		return nil
	}
	lo, _ = coerce(a.kind, lo)
	hi, _ = coerce(a.kind, hi)
	l, h := number(lo.value), number(hi.value)
	if !l.valid || !h.valid {
		return nil
	}
	integer := a.kind == "integer"
	return func(f *frame) (scalar, error) {
		x, err := a.eval(f)
		if err != nil || !x.valid {
			return scalar{}, err
		}
		ok := x.compare(sql.GE, l, integer) && x.compare(sql.LE, h, integer)
		return scalar{truth: ok != negate, valid: true}, nil
	}
}

// INTEGER math is signed and checked even for intermediate results.
func integer(op sql.Token, x, y int64) (scalar, error) {
	switch op {
	case sql.BITAND:
		return scalar{i: x & y, valid: true}, nil
	case sql.BITOR:
		return scalar{i: x | y, valid: true}, nil
	case sql.LSHIFT, sql.RSHIFT:
		left := op == sql.LSHIFT
		if y < 0 {
			left = !left
			y = -max(y, -64)
		}
		if left {
			return scalar{i: x << y, valid: true}, nil
		}
		return scalar{i: x >> y, valid: true}, nil
	case sql.PLUS:
		if z := x + y; (y >= 0) == (z >= x) {
			return scalar{i: z, valid: true}, nil
		}
	case sql.MINUS:
		if z := x - y; (y >= 0) == (z <= x) {
			return scalar{i: z, valid: true}, nil
		}
	case sql.STAR:
		if x == 0 || y == 0 {
			return scalar{valid: true}, nil
		}
		if z := x * y; !(x == -1 && y == math.MinInt64) && z/x == y {
			return scalar{i: z, valid: true}, nil
		}
	case sql.REM:
		if y == 0 {
			return scalar{}, nil
		}
		return scalar{i: x % y, valid: true}, nil
	}
	return scalar{}, fmt.Errorf("integer overflow")
}

// Only share deterministic arithmetic. Positional parameters with the
// same spelling can hold different values.
func sameNumeric(x, y sql.Expr) bool {
	switch a := x.(type) {
	case *sql.Ident:
		b, ok := y.(*sql.Ident)
		return ok && a.Name == b.Name
	case *sql.NumberLit:
		b, ok := y.(*sql.NumberLit)
		return ok && a.Value == b.Value
	case *sql.BinaryExpr:
		b, ok := y.(*sql.BinaryExpr)
		return ok && a.Op == b.Op && a.EscapeExpr == nil && b.EscapeExpr == nil && sameNumeric(a.X, b.X) && sameNumeric(a.Y, b.Y)
	case *sql.StringLit:
		b, ok := y.(*sql.StringLit)
		return ok && a.Value == b.Value
	case *sql.Call:
		b, ok := y.(*sql.Call)
		return ok && a.Name.Name == b.Name.Name && plainCall(a) && plainCall(b) &&
			!VectorFunction(a.Name.Name) && slices.EqualFunc(a.Args, b.Args, sameNumeric)
	case *sql.CastExpr:
		b, ok := y.(*sql.CastExpr)
		return ok && a.Type.String() == b.Type.String() && sameNumeric(a.X, b.X)
	case *sql.ParenExpr:
		b, ok := y.(*sql.ParenExpr)
		return ok && sameNumeric(a.X, b.X)
	}
	return false
}
