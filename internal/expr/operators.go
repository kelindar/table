package expr

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/expr-lang/expr/ast"
	sql "github.com/rqlite/sql"
)

func numeric(k string) bool { return k == "integer" || k == "number" }

func (t *translator) not(a term) (term, error) {
	if a.kind != "boolean" && a.kind != "null" {
		return term{}, fmt.Errorf("NOT requires a boolean")
	}
	return term{"boolean", t.strict(a.node, func(x ast.Node) ast.Node { return &ast.UnaryNode{Operator: "!", Node: x} })}, nil
}

// AND stops on false, OR on true. With a NULL operand only the decisive
// value of the other operand can make the result known.
func (t *translator) logic(op sql.Token, a, b term) (term, error) {
	if (a.kind != "boolean" && a.kind != "null") || (b.kind != "boolean" && b.kind != "null") {
		return term{}, fmt.Errorf("%s expects booleans", op)
	}
	decisive := constant(op == sql.OR)
	node := t.let(a.node, func(x ast.Node) ast.Node {
		return choose(binary("==", x, decisive), decisive, t.let(b.node, func(y ast.Node) ast.Node {
			return choose(binary("==", y, decisive), decisive, choose(isNull(x), constant(nil), y))
		}))
	})
	return term{"boolean", node}, nil
}

func (t *translator) binary(n *sql.BinaryExpr) (term, error) {
	a, err := t.translate(n.X)
	if err != nil {
		return term{}, err
	}
	if n.EscapeExpr != nil {
		return term{}, fmt.Errorf("LIKE ESCAPE is unsupported")
	}
	switch n.Op {
	case sql.IN, sql.NOTIN:
		list, ok := n.Y.(*sql.ExprList)
		if !ok || len(list.Exprs) == 0 {
			return term{}, fmt.Errorf("expected nonempty IN list")
		}
		values := make([]any, 0, len(list.Exprs))
		var missing bool
		for _, x := range list.Exprs {
			item, err := t.translate(x)
			if err != nil {
				return term{}, err
			}
			item, err = coerce(a.kind, item)
			if err != nil {
				return term{}, err
			}
			c, ok := item.node.(*ast.ConstantNode)
			if !ok {
				return term{}, fmt.Errorf("IN expects literals or parameters")
			}
			if c.Value == nil {
				missing = true
				continue
			}
			values = append(values, c.Value)
		}
		return term{"boolean", t.strict(a.node, func(x ast.Node) ast.Node {
			var miss any = n.Op == sql.NOTIN
			if missing {
				miss = nil
			}
			return choose(binary("in", x, constant(values)), constant(n.Op == sql.IN), constant(miss))
		})}, nil
	case sql.BETWEEN, sql.NOTBETWEEN:
		bounds, ok := n.Y.(*sql.Range)
		if !ok {
			return term{}, fmt.Errorf("expected BETWEEN bounds")
		}
		lo, err := t.translate(bounds.X)
		if err != nil {
			return term{}, err
		}
		hi, err := t.translate(bounds.Y)
		if err != nil {
			return term{}, err
		}
		var bindErr error
		node := t.let(a.node, func(x ast.Node) ast.Node {
			v := term{a.kind, x}
			left, e := t.operation(sql.GE, v, lo)
			if e != nil {
				bindErr = e
				return nil
			}
			right, e := t.operation(sql.LE, v, hi)
			if e != nil {
				bindErr = e
				return nil
			}
			result, _ := t.logic(sql.AND, left, right)
			if n.Op == sql.NOTBETWEEN {
				result, _ = t.not(result)
			}
			return result.node
		})
		return term{"boolean", node}, bindErr
	}
	b, err := t.translate(n.Y)
	if err != nil {
		return term{}, err
	}
	return t.operation(n.Op, a, b)
}

func coerce(kind string, b term) (term, error) {
	if b.kind == "null" || kind == "null" || kind == b.kind {
		return b, nil
	}
	if c, ok := b.node.(*ast.ConstantNode); ok {
		switch {
		case kind == "number" && b.kind == "integer":
			i := c.Value.(int64)
			if int64(float64(i)) == i {
				return term{kind, constant(float64(i))}, nil
			}
		case kind == "date" && b.kind == "text":
			date, err := time.Parse(time.RFC3339Nano, c.Value.(string))
			if err == nil && time.Unix(0, date.UnixNano()).Equal(date) {
				return term{kind, constant(date.UTC())}, nil
			}
		}
	}
	return term{}, fmt.Errorf("incompatible types %s and %s", kind, b.kind)
}

func (t *translator) operation(op sql.Token, a, b term) (term, error) {
	if op == sql.AND || op == sql.OR {
		return t.logic(op, a, b)
	}
	if op == sql.LIKE || op == sql.NOTLIKE {
		c, ok := b.node.(*ast.ConstantNode)
		if !ok || a.kind != "text" || b.kind != "text" {
			return term{}, fmt.Errorf("LIKE requires text and a constant pattern")
		}
		pattern := strings.NewReplacer("%", ".*", "_", ".").Replace(regexp.QuoteMeta(c.Value.(string)))
		v := term{"boolean", t.strict(a.node, func(x ast.Node) ast.Node {
			return binary("matches", x, &ast.StringNode{Value: "(?s)^" + pattern + "$"})
		})}
		if op == sql.NOTLIKE {
			return t.not(v)
		}
		return v, nil
	}
	kind := "boolean"
	operator := op.String()
	switch op {
	case sql.PLUS, sql.MINUS, sql.STAR, sql.SLASH, sql.REM:
		if (!numeric(a.kind) && a.kind != "null") || (!numeric(b.kind) && b.kind != "null") {
			return term{}, fmt.Errorf("%s requires numeric values", op)
		}
		kind = "integer"
		if a.kind == "number" || b.kind == "number" || op == sql.SLASH {
			kind = "number"
		}
		if op == sql.REM && kind != "integer" {
			return term{}, fmt.Errorf("remainder requires integers")
		}
	case sql.CONCAT:
		if a.kind != "text" || b.kind != "text" {
			return term{}, fmt.Errorf("concatenation requires text")
		}
		operator, kind = "+", "text"
	case sql.EQ, sql.NE, sql.GE, sql.GT, sql.LE, sql.LT:
		if a.kind == "vector" || a.kind == "json" || a.kind == "blob" {
			return term{}, fmt.Errorf("unsupported comparison for %s", a.kind)
		}
		var err error
		if a.kind == "integer" && b.kind == "number" {
			if _, ok := a.node.(*ast.ConstantNode); ok {
				a, err = coerce(b.kind, a)
			} else {
				err = fmt.Errorf("expected integer comparison")
			}
		} else {
			b, err = coerce(a.kind, b)
		}
		if err != nil {
			return term{}, err
		}
		if op == sql.EQ {
			operator = "=="
		}
		if op == sql.NE {
			operator = "!="
		}
	default:
		return term{}, fmt.Errorf("unsupported SQL operator %s", op)
	}
	node := t.strict(a.node, func(x ast.Node) ast.Node {
		return t.strict(b.node, func(y ast.Node) ast.Node {
			switch {
			case kind == "integer":
				return t.call(func(args ...any) (any, error) { return integer(op, args[0], args[1]) }, x, y)
			case op == sql.SLASH:
				return choose(binary("==", y, constant(int64(0))), constant(nil), binary("/", x, y))
			case a.kind == "boolean" && op != sql.EQ && op != sql.NE:
				return binary(operator, choose(x, constant(1), constant(0)), choose(y, constant(1), constant(0)))
			default:
				return binary(operator, x, y)
			}
		})
	})
	return term{kind, node}, nil
}

// Expr normally uses machine-sized ints. Keep INTEGER math signed and
// checked on every platform, including intermediate results.
func integer(op sql.Token, a, b any) (any, error) {
	asInt := func(v any) int64 {
		if n, ok := v.(int); ok {
			return int64(n)
		}
		return v.(int64)
	}
	x, y := asInt(a), asInt(b)
	switch op {
	case sql.PLUS:
		if z := x + y; (y >= 0) == (z >= x) {
			return z, nil
		}
	case sql.MINUS:
		if z := x - y; (y >= 0) == (z <= x) {
			return z, nil
		}
	case sql.STAR:
		if x == 0 || y == 0 {
			return int64(0), nil
		}
		if z := x * y; !(x == -1 && y == math.MinInt64) && z/x == y {
			return z, nil
		}
	case sql.REM:
		if y == 0 {
			return nil, nil
		}
		return x % y, nil
	}
	return nil, fmt.Errorf("integer overflow")
}
