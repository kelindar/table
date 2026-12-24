package expr

import (
	"fmt"
	"strings"
	"time"

	"github.com/expr-lang/expr/ast"
	"github.com/kelindar/table/internal/search"
	sql "github.com/rqlite/sql"
)

func numeric(k string) bool { return k == "integer" || k == "number" }

func (t *translator) not(a term) (term, error) {
	if a.kind != "boolean" && a.kind != "null" {
		return term{}, fmt.Errorf("NOT requires a boolean")
	}
	return term{kind: "boolean", node: t.strict(t.node(a), func(x ast.Node) ast.Node { return &ast.UnaryNode{Operator: "!", Node: x} })}, nil
}

// AND stops on false, OR on true. With a NULL operand only the decisive
// value of the other operand can make the result known.
func (t *translator) logic(op sql.Token, a, b term) (term, error) {
	if (a.kind != "boolean" && a.kind != "null") || (b.kind != "boolean" && b.kind != "null") {
		return term{}, fmt.Errorf("%s expects booleans", op)
	}
	decisive := constant(op == sql.OR)
	node := t.let(t.node(a), func(x ast.Node) ast.Node {
		return choose(binary("==", x, decisive), decisive, t.let(t.node(b), func(y ast.Node) ast.Node {
			return choose(binary("==", y, decisive), decisive, choose(isNull(x), constant(nil), y))
		}))
	})
	return term{kind: "boolean", node: node}, nil
}

func (t *translator) binary(n *sql.BinaryExpr) (term, error) {
	a, err := t.translate(n.X)
	if err != nil {
		return term{}, err
	}
	if n.EscapeExpr != nil {
		pattern, err := t.translate(n.Y)
		if err != nil {
			return term{}, err
		}
		esc, err := t.translate(n.EscapeExpr)
		if err != nil {
			return term{}, err
		}
		e, ok := esc.node.(*ast.ConstantNode)
		if !ok || esc.kind != "text" || len([]rune(e.Value.(string))) != 1 {
			return term{}, fmt.Errorf("ESCAPE requires a single character")
		}
		return t.like(n.Op, a, pattern, e.Value.(string))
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
		if a.eval != nil && numeric(a.kind) {
			return term{kind: "boolean", eval: membership(a, values, missing, n.Op == sql.NOTIN)}, nil
		}
		return term{kind: "boolean", node: t.strict(t.node(a), func(x ast.Node) ast.Node {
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
		if eval := between(a, lo, hi, n.Op == sql.NOTBETWEEN); eval != nil {
			return term{kind: "boolean", eval: eval}, nil
		}
		var bindErr error
		node := t.let(t.node(a), func(x ast.Node) ast.Node {
			v := term{kind: a.kind, node: x}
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
			return t.node(result)
		})
		return term{kind: "boolean", node: node}, bindErr
	}
	b, err := t.translate(n.Y)
	if err != nil {
		return term{}, err
	}
	if a.eval != nil && b.eval != nil && sameNumeric(n.X, n.Y) {
		if eval := fuse(n.Op, a.kind, a, b, true); eval != nil && (n.Op == sql.PLUS || n.Op == sql.MINUS || n.Op == sql.STAR) {
			return term{kind: a.kind, eval: eval}, nil
		}
	}
	return t.operation(n.Op, a, b)
}

func coerce(kind string, b term) (term, error) {
	if b.kind == "null" || kind == "null" || kind == b.kind || kind == "scalar" || b.kind == "scalar" {
		return b, nil
	}
	if b.parameter && b.kind == "integer" && kind == "number" {
		read := b.eval
		return term{kind: "number", eval: func(env any) (scalar, error) {
			v, err := read(env)
			v.f = float64(v.i)
			return v, err
		}}, nil
	}
	if c, ok := b.node.(*ast.ConstantNode); ok {
		switch {
		case kind == "number" && b.kind == "integer":
			i := c.Value.(int64)
			if int64(float64(i)) == i {
				return term{kind: kind, node: constant(float64(i))}, nil
			}
		case kind == "date" && b.kind == "text":
			date, err := time.Parse(time.RFC3339Nano, c.Value.(string))
			if err == nil && time.Unix(0, date.UnixNano()).Equal(date) {
				return term{kind: kind, node: constant(date.UTC())}, nil
			}
		}
	}
	return term{}, fmt.Errorf("incompatible types %s and %s", kind, b.kind)
}

func (t *translator) operation(op sql.Token, a, b term) (term, error) {
	if op == sql.JSON_EXTRACT_JSON || op == sql.JSON_EXTRACT_SQL {
		name := "->"
		if op == sql.JSON_EXTRACT_SQL {
			name = "->>"
		}
		return t.scalar(name, []term{a, b})
	}
	if op == sql.AND || op == sql.OR {
		return t.logic(op, a, b)
	}
	if op == sql.LIKE || op == sql.NOTLIKE {
		return t.like(op, a, b, "")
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
			if _, ok := a.node.(*ast.ConstantNode); ok || a.parameter {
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
	if eval := fuse(op, kind, a, b, false); eval != nil {
		return term{kind: kind, eval: eval}, nil
	}
	node := t.strict(t.node(a), func(x ast.Node) ast.Node {
		return t.strict(t.node(b), func(y ast.Node) ast.Node {
			switch {
			case kind == "boolean" && (a.nocase || b.nocase) && a.kind == "text" && b.kind == "text":
				lower := func(n ast.Node) ast.Node {
					return t.call(func(args ...any) (any, error) { return strings.ToLower(args[0].(string)), nil }, n)
				}
				return binary(operator, lower(x), lower(y))
			case kind == "integer":
				return t.call(func(args ...any) (any, error) { return integerValue(op, args[0], args[1]) }, x, y)
			case op == sql.SLASH:
				return choose(binary("==", y, constant(int64(0))), constant(nil), binary("/", x, y))
			case a.kind == "boolean" && op != sql.EQ && op != sql.NE:
				return binary(operator, choose(x, constant(1), constant(0)), choose(y, constant(1), constant(0)))
			default:
				return binary(operator, x, y)
			}
		})
	})
	return term{kind: kind, node: node}, nil
}

func integerValue(op sql.Token, a, b any) (any, error) {
	s, err := integer(op, asInteger(a), asInteger(b))
	if err != nil || !s.valid {
		return nil, err
	}
	return s.i, nil
}

func (t *translator) like(op sql.Token, a, b term, escape string) (term, error) {
	c, ok := b.node.(*ast.ConstantNode)
	if !ok || (a.kind != "text" && a.kind != "scalar") || b.kind != "text" {
		return term{}, fmt.Errorf("LIKE requires text and a constant pattern")
	}
	match, err := search.Pattern(c.Value.(string), escape, a.nocase || b.nocase)
	if err != nil {
		return term{}, err
	}
	v := term{kind: "boolean", node: t.strict(t.node(a), func(x ast.Node) ast.Node {
		return t.call(func(args ...any) (any, error) {
			text, ok := args[0].(string)
			if !ok {
				return nil, fmt.Errorf("LIKE expects text")
			}
			return match(text), nil
		}, x)
	})}
	if op == sql.NOTLIKE {
		return t.not(v)
	}
	return v, nil
}
