package expr

import (
	"cmp"
	"fmt"
	"strings"

	"github.com/expr-lang/expr/ast"
	sql "github.com/rqlite/sql"
)

// Bind all arguments in source order. Constant lists share a lookup across rows.
func (t *translator) inList(a term, list []sql.Expr, negate bool) (term, error) {
	if len(list) == 0 {
		return term{kind: "boolean", node: constant(negate)}, nil
	}
	items := make([]term, len(list))
	values := make([]any, 0, len(list))
	missing, dynamic := false, false
	for i, x := range list {
		v, err := t.translate(x)
		if err != nil {
			return term{}, err
		}
		items[i] = v
		v, err = coerce(a.kind, v)
		c, ok := v.node.(*ast.ConstantNode)
		if err != nil || !ok || a.kind == "scalar" || v.nocase && !a.nocase {
			dynamic = true
			continue
		}
		if c.Value == nil {
			missing = true
			continue
		}
		key := c.Value
		if a.nocase && v.kind == "text" {
			key = strings.ToLower(key.(string))
		}
		values = append(values, key)
	}
	if dynamic {
		var bindErr error
		node := t.letCase(a, func(left term) ast.Node {
			var result term
			for i, item := range items {
				test, err := t.operation(sql.EQ, left, item)
				if err != nil {
					bindErr = err
					return constant(nil)
				}
				if i == 0 {
					result = test
				} else {
					result, _ = t.logic(sql.OR, result, test)
				}
			}
			if negate {
				result, _ = t.not(result)
			}
			return t.node(result)
		})
		return term{kind: "boolean", node: node}, bindErr
	}
	if a.eval != nil && numeric(a.kind) {
		return term{kind: "boolean", eval: membership(a, values, missing, negate)}, nil
	}
	if a.kind == "json" || a.kind == "blob" || a.kind == "vector" {
		return term{}, fmt.Errorf("unsupported IN operand %s", a.kind)
	}
	if read := a.text; read != nil {
		keys := make([]string, len(values))
		for i, v := range values {
			keys[i] = v.(string)
		}
		has := contains(keys)
		return term{kind: "boolean", eval: func(any) (scalar, error) {
			v, ok := read()
			if a.nocase {
				v = strings.ToLower(v)
			}
			found := has(v)
			return scalar{truth: found != negate, valid: ok && (found || !missing)}, nil
		}}, nil
	}
	has := contains(values)
	return t.invoke("boolean", []term{a}, func(args []any) (any, error) {
		key := args[0]
		if a.nocase && a.kind == "text" {
			key = strings.ToLower(key.(string))
		}
		if has(key) {
			return !negate, nil
		}
		if missing {
			return nil, nil
		}
		return negate, nil
	}), nil
}

func (t *translator) identity(op sql.Token, a, b term) (term, error) {
	if b.kind == "boolean" && numeric(a.kind) {
		if _, ok := b.node.(*ast.ConstantNode); ok {
			truth, err := t.operation(sql.NE, a, term{kind: "integer", node: constant(int64(0))})
			if err != nil {
				return term{}, err
			}
			a = truth
		}
	}
	var bindErr error
	node := t.letCase(a, func(x term) ast.Node {
		return t.letCase(b, func(y term) ast.Node {
			if x.kind == "null" {
				return isNull(y.node)
			}
			if y.kind == "null" {
				return isNull(x.node)
			}
			eq, err := t.operation(sql.EQ, x, y)
			if err != nil {
				bindErr = err
				return constant(nil)
			}
			return choose(isNull(x.node), isNull(y.node), choose(isNull(y.node), constant(false), t.node(eq)))
		})
	})
	v := term{kind: "boolean", node: node}
	if bindErr != nil {
		return term{}, bindErr
	}
	if op == sql.ISNOT || op == sql.ISDISTINCT {
		return t.not(v)
	}
	return v, nil
}

func numericOrder(x, y any) (int, bool) {
	a, b := number(x), number(y)
	if !a.valid || !b.valid {
		return 0, false
	}
	_, af := x.(float64)
	_, bf := y.(float64)
	switch {
	case af && bf:
		return cmp.Compare(a.f, b.f), true
	case af:
		return -CompareReal(b.i, a.f), true
	case bf:
		return CompareReal(a.i, b.f), true
	default:
		return cmp.Compare(a.i, b.i), true
	}
}

func scalarOrder(op sql.Token, x, y any) (any, error) {
	if a, ok := x.(string); ok {
		if b, ok := y.(string); ok {
			return compare(op, int64(strings.Compare(a, b)), 0), nil
		}
	}
	if op == sql.EQ || op == sql.NE {
		return (x == y) == (op == sql.EQ), nil
	}
	_, xs := x.(string)
	_, ys := y.(string)
	if xs != ys {
		return compare(op, int64(cmp.Compare(boolInt(xs), boolInt(ys))), 0), nil
	}
	return nil, fmt.Errorf("incompatible comparison %T and %T", x, y)
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
func arithmetic(op sql.Token, x, y any) (any, error) {
	a, b := number(x), number(y)
	if !a.valid || !b.valid {
		return nil, fmt.Errorf("%s requires numeric values", op)
	}
	_, af := x.(float64)
	_, bf := y.(float64)
	if !af && !bf && op != sql.SLASH {
		return integerValue(op, x, y)
	}
	if !af {
		a.f = float64(a.i)
	}
	if !bf {
		b.f = float64(b.i)
	}
	switch op {
	case sql.PLUS:
		return a.f + b.f, nil
	case sql.MINUS:
		return a.f - b.f, nil
	case sql.STAR:
		return a.f * b.f, nil
	case sql.SLASH:
		if b.f == 0 {
			return nil, nil
		}
		return a.f / b.f, nil
	default:
		return nil, fmt.Errorf("remainder requires integers")
	}
}

// Rows compare lexicographically. A NULL before the first difference
// makes an ordering unknown. Equality can still be disproved by a later pair.
func (t *translator) rows(op sql.Token, left *sql.ExprList, right sql.Expr) (term, error) {
	r, ok := right.(*sql.ExprList)
	if !ok || len(left.Exprs) < 2 {
		return term{}, fmt.Errorf("expected equal row widths")
	}
	n := len(left.Exprs)
	parts := make([]term, n*2)
	bind := func(row *sql.ExprList, dst []term) error {
		if len(row.Exprs) != n {
			return fmt.Errorf("expected equal row widths")
		}
		for i, arg := range row.Exprs {
			v, err := t.translate(arg)
			if err != nil {
				return err
			}
			dst[i] = v
		}
		return nil
	}
	if err := bind(left, parts[:n]); err != nil {
		return term{}, err
	}
	if op == sql.IN || op == sql.NOTIN {
		result := term{kind: "boolean", node: constant(false)}
		for _, arg := range r.Exprs {
			row, ok := arg.(*sql.ExprList)
			if !ok {
				return term{}, fmt.Errorf("expected row in IN list")
			}
			if err := bind(row, parts[n:]); err != nil {
				return term{}, err
			}
			eq, err := t.rowComparison(sql.EQ, parts, n)
			if err != nil {
				return term{}, err
			}
			result, _ = t.logic(sql.OR, result, eq)
		}
		if op == sql.NOTIN {
			return t.not(result)
		}
		return result, nil
	}
	if err := bind(r, parts[n:]); err != nil {
		return term{}, err
	}
	return t.rowComparison(op, parts, n)
}
func (t *translator) rowComparison(op sql.Token, parts []term, n int) (term, error) {
	if op == sql.EQ || op == sql.NE {
		var result term
		for i := range n {
			eq, err := t.operation(sql.EQ, parts[i], parts[i+n])
			if err != nil {
				return term{}, err
			}
			if i == 0 {
				result = eq
			} else {
				result, _ = t.logic(sql.AND, result, eq)
			}
		}
		if op == sql.NE {
			return t.not(result)
		}
		return result, nil
	}
	if op != sql.LT && op != sql.GT && op != sql.LE && op != sql.GE {
		return term{}, fmt.Errorf("invalid row comparison")
	}
	if eval := rowOrder(op, parts[:n], parts[n:]); eval != nil {
		return term{kind: "boolean", eval: eval}, nil
	}
	last, err := t.operation(op, parts[n-1], parts[2*n-1])
	if err != nil {
		return term{}, err
	}
	tail := t.node(last)
	for i := n - 2; i >= 0; i-- {
		tail = t.letCase(parts[i], func(x term) ast.Node {
			return t.letCase(parts[i+n], func(y term) ast.Node {
				eq, e := t.operation(sql.EQ, x, y)
				if e != nil {
					err = e
					return constant(nil)
				}
				test, e := t.operation(op, x, y)
				if e != nil {
					err = e
					return constant(nil)
				}
				return choose(binary("==", t.node(eq), constant(true)), tail, t.node(test))
			})
		})
		if err != nil {
			return term{}, err
		}
	}
	return term{kind: "boolean", node: tail}, nil
}

// Direct keyset filters avoid boxing the sort key or reading later
// columns when an earlier key has already decided the comparison.
func rowOrder(op sql.Token, left, right []term) evaluator {
	steps := make([]evaluator, len(left))
	for i, x := range left {
		y := right[i]
		if x.text != nil && !x.nocase && !y.nocase && y.kind == "text" {
			read := y.text
			if c, ok := y.node.(*ast.ConstantNode); ok {
				read = func() (string, bool) { return c.Value.(string), true }
			}
			if read == nil {
				return nil
			}
			steps[i] = func(any) (scalar, error) {
				a, ok := x.text()
				b, valid := read()
				return scalar{i: int64(strings.Compare(a, b)), valid: ok && valid}, nil
			}
		} else {
			steps[i] = fuse(op, "ordering", x, y, false)
			if steps[i] == nil {
				return nil
			}
		}
	}
	return func(env any) (scalar, error) {
		for _, step := range steps {
			v, err := step(env)
			if err != nil || !v.valid {
				return scalar{}, err
			}
			if v.i != 0 {
				return scalar{truth: compare(op, v.i, 0), valid: true}, nil
			}
		}
		return scalar{truth: op == sql.LE || op == sql.GE, valid: true}, nil
	}
}
