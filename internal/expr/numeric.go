package expr

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/expr-lang/expr/ast"
	sql "github.com/rqlite/sql"
)

// Keep numeric subtrees unboxed until they cross into the VM or a result
// column. A missing value short-circuits its right operand just like strict.
type scalar struct {
	i     int64
	f     float64
	truth bool
	valid bool
}

type evaluator func(any) (scalar, error)

func (v term) boxed(env any) (any, error) {
	s, err := v.eval(env)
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

// A mixed tree calls the typed subtree as one Expr function.
// Keep this lazy so CASE and COALESCE evaluate only the selected branch.
func (t *translator) node(v term) ast.Node {
	if v.eval == nil {
		return v.node
	}
	if t.env {
		return t.call(func(args ...any) (any, error) { return v.boxed(args[0]) }, &ast.IdentifierNode{Value: "$env"})
	}
	return t.call(func(...any) (any, error) { return v.boxed(nil) })
}

func number(value any) scalar {
	switch n := value.(type) {
	case int:
		return scalar{i: int64(n), valid: true}
	case int64:
		return scalar{i: n, valid: true}
	case float64:
		return scalar{f: n, valid: true}
	default:
		return scalar{}
	}
}

func literalNumber(v term) scalar {
	if c, ok := v.node.(*ast.ConstantNode); ok {
		return number(c.Value)
	}
	return scalar{}
}

func (x scalar) compare(op sql.Token, y scalar, integer bool) bool {
	if integer {
		return compare(op, x.i, y.i)
	}
	return compare(op, x.f, y.f)
}

func compare[T int64 | float64](op sql.Token, x, y T) bool {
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
	left, right := a.eval, b.eval
	l, r := literalNumber(a), literalNumber(b)
	if left == nil && !l.valid || right == nil && !r.valid {
		return nil
	}
	ai, bi := a.kind == "integer", b.kind == "integer"
	return func(env any) (scalar, error) {
		x, y := l, r
		var err error
		if left != nil {
			x, err = left(env)
			if err != nil || !x.valid {
				return scalar{}, err
			}
		}
		if reuse {
			y = x
		} else if right != nil {
			y, err = right(env)
			if err != nil || !y.valid {
				return scalar{}, err
			}
		}
		if kind == "integer" {
			return integer(op, x.i, y.i)
		}
		if kind == "ordering" {
			var c int
			switch {
			case ai && bi:
				c = cmp.Compare(x.i, y.i)
			case ai:
				c = CompareReal(x.i, y.f)
			case bi:
				c = -CompareReal(y.i, x.f)
			default:
				c = cmp.Compare(x.f, y.f)
			}
			return scalar{i: int64(c), valid: true}, nil
		}
		if kind == "boolean" {
			if ai != bi {
				c := CompareReal(x.i, y.f)
				if bi {
					c = -CompareReal(y.i, x.f)
				}
				return scalar{truth: compare(op, int64(c), 0), valid: true}, nil
			}
			return scalar{truth: x.compare(op, y, ai), valid: true}, nil
		}
		if ai {
			x.f = float64(x.i)
		}
		if bi {
			y.f = float64(y.i)
		}
		switch op {
		case sql.PLUS:
			x.f += y.f
		case sql.MINUS:
			x.f -= y.f
		case sql.STAR:
			x.f *= y.f
		case sql.SLASH:
			if y.f == 0 {
				return scalar{}, nil
			}
			x.f /= y.f
		}
		return x, nil
	}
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

// Use a typed map for large lists so a probe never boxes its key.
func contains[T comparable](values []T) func(T) bool {
	if len(values) < 8 {
		return func(x T) bool { return slices.Contains(values, x) }
	}
	set := make(map[T]struct{}, len(values))
	for _, x := range values {
		set[x] = struct{}{}
	}
	return func(x T) bool { _, ok := set[x]; return ok }
}

func membership(a term, values []any, missing, negate bool) evaluator {
	keys := make([]scalar, len(values))
	for i, v := range values {
		keys[i] = number(v)
	}
	has := contains(keys)
	return func(env any) (scalar, error) {
		x, err := a.eval(env)
		if err != nil || !x.valid {
			return scalar{}, err
		}
		// Ignore scratch fields left by arithmetic.
		if a.kind == "number" {
			x.i = 0
		} else {
			x.f = 0
		}
		found := has(x)
		return scalar{truth: found != negate, valid: found || !missing}, nil
	}
}

// A constant range needs only one evaluation of its input. Dynamic and
// NULL bounds keep the VM's three-valued AND semantics.
func between(a, lo, hi term, negate bool) evaluator {
	if a.eval == nil || !numeric(a.kind) {
		return nil
	}
	lo, _ = coerce(a.kind, lo)
	hi, _ = coerce(a.kind, hi)
	l, h := literalNumber(lo), literalNumber(hi)
	if !l.valid || !h.valid {
		return nil
	}
	integer := a.kind == "integer"
	return func(env any) (scalar, error) {
		x, err := a.eval(env)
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
		return ok && a.Op == b.Op && sameNumeric(a.X, b.X) && sameNumeric(a.Y, b.Y)
	case *sql.StringLit:
		b, ok := y.(*sql.StringLit)
		return ok && a.Value == b.Value
	case *sql.Call:
		b, ok := y.(*sql.Call)
		if !ok || a.Name.Name != b.Name.Name || len(a.Args) != len(b.Args) || a.Filter != nil || b.Filter != nil || a.Over != nil || b.Over != nil || VectorFunction(a.Name.Name) {
			return false
		}
		for i, x := range a.Args {
			if !sameNumeric(x, b.Args[i]) {
				return false
			}
		}
		return true
	case *sql.CastExpr:
		b, ok := y.(*sql.CastExpr)
		return ok && a.Type.String() == b.Type.String() && sameNumeric(a.X, b.X)
	case *sql.ParenExpr:
		b, ok := y.(*sql.ParenExpr)
		return ok && sameNumeric(a.X, b.X)
	}
	return false
}
