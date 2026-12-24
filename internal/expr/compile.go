// Package expr translates the supported SQL expression tree directly to
// Expr bytecode. SQL identifiers never become arbitrary Expr source or calls.
package expr

import (
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/builtin"
	"github.com/expr-lang/expr/compiler"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/parser"
	"github.com/expr-lang/expr/vm"
	sql "github.com/rqlite/sql"
)

// Input is a bound SQL leaf. Read is used for row access, Env for the
// single scalar supplied to a column check. Otherwise Value is a constant.
type Input struct {
	Kind  string
	Value any
	Read  func() any
	Env   bool
}

// Constant preserves SQL driver types, including signed 64-bit integers.
func Constant(v any) (Input, error) {
	var k string
	switch v.(type) {
	case nil:
		k = "null"
	case int64:
		k = "integer"
	case float64:
		k = "number"
	case bool:
		k = "boolean"
	case string:
		k = "text"
	case []byte:
		k = "blob"
	case time.Time:
		k = "date"
	default:
		return Input{}, fmt.Errorf("unsupported expression value %T", v)
	}
	return Input{Kind: k, Value: v}, nil
}

// Literal converts a scalar SQL literal without narrowing integer values.
func Literal(x sql.Expr) (any, error) {
	var lit string
	switch n := x.(type) {
	case *sql.BoolLit:
		return n.Value, nil
	case *sql.BlobLit:
		return hex.DecodeString(n.Value)
	case *sql.StringLit:
		return n.Value, nil
	case *sql.NullLit:
		return nil, nil
	case *sql.NumberLit:
		lit = n.Value
	case *sql.UnaryExpr:
		num, ok := n.X.(*sql.NumberLit)
		if !ok || (n.Op != sql.MINUS && n.Op != sql.PLUS) {
			return nil, fmt.Errorf("expected signed number")
		}
		lit = n.Op.String() + num.Value
	default:
		return nil, fmt.Errorf("expected literal or ?")
	}
	if strings.ContainsAny(lit, ".eE") {
		return strconv.ParseFloat(lit, 64)
	}
	return strconv.ParseInt(lit, 10, 64)
}

// Program owns the compiled code. SQL creates a runner per execution.
// A check's program has no mutable bindings and can be shared by writers.
type Program struct {
	Kind string
	code *vm.Program
}

// Runner returns a reusable, single-goroutine evaluator.
func (p *Program) Runner() func(any) (any, error) {
	var machine vm.VM
	return func(env any) (any, error) {
		v, err := machine.Run(p.code, env)
		// Pooled check runners must release the previous cell, including blobs.
		if env != nil {
			clear(machine.Variables)
			clear(machine.Stack[:cap(machine.Stack)])
		}
		if err != nil {
			return nil, err
		}
		switch n := v.(type) {
		case int:
			return int64(n), nil
		case float64:
			if math.IsNaN(n) || math.IsInf(n, 0) {
				return nil, fmt.Errorf("non-finite result")
			}
		}
		return v, nil
	}
}

type term struct {
	kind string
	node ast.Node
}

type translator struct {
	bind   func(sql.Expr) (Input, error)
	config conf.Config
	next   int
}

// Compile binds leaves once in source order. The caller supplies only
// columns, placeholders, and specialized native calls such as cosine_distance.
func Compile(x sql.Expr, bind func(sql.Expr) (Input, error)) (*Program, error) {
	t := translator{bind: bind, config: conf.Config{ShortCircuit: true, Optimize: true, Functions: make(map[string]*builtin.Function)}}
	v, err := t.translate(x)
	if err != nil {
		return nil, err
	}
	code, err := compiler.Compile(&parser.Tree{Node: v.node}, &t.config)
	if err != nil {
		return nil, fmt.Errorf("compile SQL expression: %w", err)
	}
	return &Program{Kind: v.kind, code: code}, nil
}

func constant(v any) ast.Node { return &ast.ConstantNode{Value: v} }
func binary(op string, a, b ast.Node) ast.Node {
	return &ast.BinaryNode{Operator: op, Left: a, Right: b}
}
func choose(test, yes, no ast.Node) ast.Node {
	return &ast.ConditionalNode{Cond: test, Exp1: yes, Exp2: no}
}
func isNull(x ast.Node) ast.Node { return binary("==", x, constant(nil)) }
func (t *translator) call(fn func(...any) (any, error), args ...ast.Node) ast.Node {
	name := "fn" + strconv.Itoa(len(t.config.Functions))
	t.config.Functions[name] = &builtin.Function{Name: name, Func: fn}
	return &ast.CallNode{Callee: &ast.IdentifierNode{Value: name}, Arguments: args}
}

// let evaluates a nullable operand once, even if the translation tests
// it for NULL and then uses it in a second instruction.
func (t *translator) let(x ast.Node, body func(ast.Node) ast.Node) ast.Node {
	if _, ok := x.(*ast.ConstantNode); ok {
		return body(x)
	}
	t.next++
	name := "v" + strconv.Itoa(t.next)
	return &ast.VariableDeclaratorNode{Name: name, Value: x, Expr: body(&ast.IdentifierNode{Value: name})}
}

func (t *translator) strict(x ast.Node, body func(ast.Node) ast.Node) ast.Node {
	if v, ok := x.(*ast.ConstantNode); ok {
		if v.Value == nil {
			return x
		}
		return body(x)
	}
	return t.let(x, func(a ast.Node) ast.Node { return choose(isNull(a), constant(nil), body(a)) })
}

func (t *translator) translate(x sql.Expr) (term, error) {
	switch n := x.(type) {
	case *sql.ParenExpr:
		return t.translate(n.X)
	case *sql.BinaryExpr:
		return t.binary(n)
	case *sql.CaseExpr:
		return t.caseExpr(n)
	case *sql.Null:
		a, err := t.translate(n.X)
		if err != nil {
			return term{}, err
		}
		op := "=="
		if n.Op == sql.NOTNULL {
			op = "!="
		}
		return term{"boolean", binary(op, a.node, constant(nil))}, nil
	case *sql.UnaryExpr:
		if _, literal := n.X.(*sql.NumberLit); !literal || n.Op == sql.NOT {
			a, err := t.translate(n.X)
			if err != nil {
				return term{}, err
			}
			switch {
			case n.Op == sql.NOT:
				return t.not(a)
			case (n.Op == sql.MINUS || n.Op == sql.PLUS) && numeric(a.kind):
				if n.Op == sql.PLUS {
					return a, nil
				}
				return t.operation(sql.MINUS, term{"integer", constant(int64(0))}, a)
			default:
				return term{}, fmt.Errorf("unsupported unary %s on %s", n.Op, a.kind)
			}
		}
	case *sql.Call:
		if n.Schema != nil || n.Filter != nil || n.Over != nil || n.Distinct.IsValid() || n.All.IsValid() || n.Star.IsValid() {
			return term{}, fmt.Errorf("unsupported function clause")
		}
		if !strings.EqualFold(n.Name.Name, "cosine_distance") {
			return t.function(n)
		}
	}
	switch x.(type) {
	case *sql.Ident, *sql.BindExpr, *sql.Call:
		in, err := t.bind(x)
		if err != nil {
			return term{}, err
		}
		switch {
		case in.Env:
			return term{in.Kind, &ast.IdentifierNode{Value: "$env"}}, nil
		case in.Read != nil:
			return term{in.Kind, t.call(func(...any) (any, error) { return in.Read(), nil })}, nil
		default:
			return term{in.Kind, constant(in.Value)}, nil
		}
	}
	value, err := Literal(x)
	if err != nil {
		return term{}, err
	}
	in, err := Constant(value)
	return term{in.Kind, constant(value)}, err
}

// Keep CASE and COALESCE branches lazy. Mixed output types would make
// ordering ambiguous, so resolve one non-null result type before execution.
func branches(values []term) (string, error) {
	kind := "null"
	for _, v := range values {
		if kind == "null" || v.kind == "number" {
			kind = v.kind
		}
	}
	for i, v := range values {
		converted, err := coerce(kind, v)
		if err != nil {
			return "", err
		}
		values[i] = converted
	}
	return kind, nil
}

func (t *translator) caseExpr(n *sql.CaseExpr) (term, error) {
	if n.Operand != nil {
		return term{}, fmt.Errorf("use CASE WHEN with boolean conditions")
	}
	var conditions []ast.Node
	var values []term
	for _, block := range n.Blocks {
		cond, err := t.translate(block.Condition)
		if err != nil {
			return term{}, err
		}
		if cond.kind != "boolean" && cond.kind != "null" {
			return term{}, fmt.Errorf("CASE WHEN expects a boolean")
		}
		v, err := t.translate(block.Body)
		if err != nil {
			return term{}, err
		}
		conditions = append(conditions, cond.node)
		values = append(values, v)
	}
	fallback := term{"null", constant(nil)}
	if n.ElseExpr != nil {
		v, err := t.translate(n.ElseExpr)
		if err != nil {
			return term{}, err
		}
		fallback = v
	}
	values = append(values, fallback)
	kind, err := branches(values)
	if err != nil {
		return term{}, err
	}
	result := values[len(values)-1].node
	for i := len(conditions) - 1; i >= 0; i-- {
		result = choose(binary("==", conditions[i], constant(true)), values[i].node, result)
	}
	return term{kind, result}, nil
}

func (t *translator) function(n *sql.Call) (term, error) {
	name := strings.ToLower(n.Name.Name)
	if name == "coalesce" && len(n.Args) >= 2 {
		values := make([]term, len(n.Args))
		for i, arg := range n.Args {
			v, err := t.translate(arg)
			if err != nil {
				return term{}, err
			}
			values[i] = v
		}
		kind, err := branches(values)
		if err != nil {
			return term{}, err
		}
		result := values[0].node
		for _, v := range values[1:] {
			result = binary("??", result, v.node)
		}
		return term{kind, result}, nil
	}
	if len(n.Args) != 1 {
		return term{}, fmt.Errorf("unsupported function or arity: %s", name)
	}
	a, err := t.translate(n.Args[0])
	if err != nil {
		return term{}, err
	}
	var kind string
	switch name {
	case "length":
		if a.kind != "text" && a.kind != "blob" && a.kind != "null" {
			return term{}, fmt.Errorf("length expects text or blob")
		}
		name, kind = "len", "integer"
	case "lower", "upper":
		if a.kind != "text" && a.kind != "null" {
			return term{}, fmt.Errorf("%s expects text", name)
		}
		kind = "text"
	default:
		return term{}, fmt.Errorf("unsupported function %q", name)
	}
	return term{kind, t.strict(a.node, func(x ast.Node) ast.Node {
		return &ast.BuiltinNode{Name: name, Arguments: []ast.Node{x}}
	})}, nil
}
