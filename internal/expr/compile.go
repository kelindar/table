// Package expr compiles SQL expressions to typed numeric operations and
// Expr bytecode. SQL identifiers never become arbitrary Expr source or calls.
package expr

import (
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/builtin"
	"github.com/expr-lang/expr/compiler"
	"github.com/expr-lang/expr/conf"
	"github.com/expr-lang/expr/parser"
	"github.com/expr-lang/expr/vm"
	"github.com/kelindar/table/internal/simd"
	sql "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

// Input is a bound SQL leaf. Read, Real and Integer read row values. Env selects the
// single scalar supplied to a column check. Otherwise Value is a constant.
type Input struct {
	Kind     string
	Value    any
	Read     func() any
	Text     func() (string, bool) // Borrowed for a predicate only.
	Real     func() (float64, bool)
	Integer  func() (int64, bool)
	Document func() (gjson.Result, bool)
	Env      bool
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
	Kind   string
	code   *vm.Program
	direct evaluator
}

// Numeric returns an unboxed evaluator for numeric SQL row expressions.
// The caller uses the component selected by Kind. VM expressions return nil.
func (p *Program) Numeric() func() (int64, float64, bool, error) {
	if p.direct == nil || !numeric(p.Kind) {
		return nil
	}
	return func() (int64, float64, bool, error) {
		v, err := p.direct(nil)
		if err == nil && v.valid && (math.IsInf(v.f, 0) || math.IsNaN(v.f)) {
			err = fmt.Errorf("non-finite result")
		}
		return v.i, v.f, v.valid, err
	}
}

// Runner returns a reusable, single-goroutine evaluator.
func (p *Program) Runner() func(any) (any, error) {
	if p.direct != nil {
		v := term{kind: p.Kind, eval: p.direct}
		return func(env any) (any, error) { return result(v.boxed(env)) }
	}
	var machine vm.VM
	return func(env any) (any, error) {
		v, err := machine.Run(p.code, env)
		// Pooled runners must release the previous cell, including blobs.
		clear(machine.Variables)
		clear(machine.Stack[:cap(machine.Stack)])
		return result(v, err)
	}
}

// Validate only the final result. Intermediate values can still be used
// by comparisons, even when a real operation overflowed.
func result(v any, err error) (any, error) {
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

type term struct {
	kind      string
	nocase    bool
	parameter bool
	document  func() (gjson.Result, bool)
	node      ast.Node
	eval      evaluator
	text      func() (string, bool)
}

type translator struct {
	bind    func(sql.Expr) (Input, error)
	resolve func(sql.Expr) (Input, error)
	config  conf.Config
	next    int
	env     bool
}

// Compile binds leaves once in source order. The caller supplies only
// columns, placeholders, and specialized native calls such as cosine_distance.
func Compile(x sql.Expr, bind func(sql.Expr) (Input, error)) (*Program, error) {
	return CompileGroup(x, bind, nil)
}

// CompileGroup lets SQL replace grouped expressions and aggregate calls
// with reads of the current group. An empty Input leaves a node unchanged.
func CompileGroup(x sql.Expr, bind, resolve func(sql.Expr) (Input, error)) (*Program, error) {
	t := translator{bind: bind, resolve: resolve, config: conf.Config{ShortCircuit: true, Optimize: true}}
	v, err := t.translate(x)
	if err != nil {
		return nil, err
	}
	if v.eval != nil {
		return &Program{Kind: v.kind, direct: v.eval}, nil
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
	if t.config.Functions == nil {
		t.config.Functions = make(map[string]*builtin.Function)
	}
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
	if t.resolve != nil {
		in, err := t.resolve(x)
		if err != nil {
			return term{}, err
		}
		if in.Read != nil {
			return term{kind: in.Kind, node: t.call(func(...any) (any, error) { return in.Read(), nil })}, nil
		}
	}
	switch n := x.(type) {
	case *sql.CollateExpr:
		v, err := t.translate(n.X)
		if err != nil {
			return term{}, err
		}
		switch strings.ToLower(n.Collation.Name.Name) {
		case "nocase":
			v.nocase = true
		case "binary":
			v.nocase = false
		default:
			return term{}, fmt.Errorf("unsupported collation %s", n.Collation.Name.Name)
		}
		return v, nil
	case *sql.CastExpr:
		return t.cast(n)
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
		return term{kind: "boolean", node: binary(op, t.node(a), constant(nil))}, nil
	case *sql.UnaryExpr:
		if _, literal := n.X.(*sql.NumberLit); !literal || n.Op == sql.NOT || n.Op == sql.BITNOT {
			a, err := t.translate(n.X)
			if err != nil {
				return term{}, err
			}
			switch {
			case n.Op == sql.BITNOT:
				if a.kind != "integer" && a.kind != "null" {
					return term{}, fmt.Errorf("bitwise NOT requires integer")
				}
				return t.operation(sql.MINUS, term{kind: "integer", node: constant(int64(-1))}, a)
			case n.Op == sql.NOT:
				return t.not(a)
			case (n.Op == sql.MINUS || n.Op == sql.PLUS) && numeric(a.kind):
				if n.Op == sql.PLUS {
					return a, nil
				}
				return t.operation(sql.MINUS, term{kind: "integer", node: constant(int64(0))}, a)
			default:
				return term{}, fmt.Errorf("unsupported unary %s on %s", n.Op, a.kind)
			}
		}
	case *sql.Call:
		if n.Schema != nil || n.Filter != nil || n.Over != nil || n.Distinct.IsValid() || n.All.IsValid() || n.Star.IsValid() {
			return term{}, fmt.Errorf("unsupported function clause")
		}
		if !VectorFunction(n.Name.Name) {
			return t.function(n)
		}
	}
	switch x.(type) {
	case *sql.Ident, *sql.BindExpr, *sql.Call, *sql.TimestampLit:
		if t.bind == nil {
			return term{}, fmt.Errorf("unbound SQL expression %s", x)
		}
		in, err := t.bind(x)
		if err != nil {
			return term{}, err
		}
		switch {
		case in.Env && numeric(in.Kind):
			t.env = true
			return term{kind: in.Kind, eval: func(env any) (scalar, error) { return number(env), nil }}, nil
		case in.Env:
			return term{kind: in.Kind, node: &ast.IdentifierNode{Value: "$env"}}, nil
		case in.Real != nil:
			read := in.Real
			return term{kind: in.Kind, eval: func(any) (scalar, error) { n, ok := read(); return scalar{f: n, valid: ok}, nil }}, nil
		case in.Integer != nil:
			read := in.Integer
			_, param := x.(*sql.BindExpr)
			return term{kind: in.Kind, parameter: param, eval: func(any) (scalar, error) { n, ok := read(); return scalar{i: n, valid: ok}, nil }}, nil
		case in.Read != nil:
			return term{kind: in.Kind, text: in.Text, document: in.Document, node: t.call(func(...any) (any, error) { return in.Read(), nil })}, nil
		default:
			return term{kind: in.Kind, node: constant(in.Value)}, nil
		}
	}
	value, err := Literal(x)
	if err != nil {
		return term{}, err
	}
	in, err := Constant(value)
	return term{kind: in.Kind, node: constant(value)}, err
}

// Keep CASE and COALESCE branches lazy. Mixed output types would make
// ordering ambiguous, so resolve one non-null result type before execution.
func branches(values []term) (string, error) {
	kind := "null"
	for _, v := range values {
		if v.kind == "scalar" {
			kind = "scalar"
			break
		}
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
	var operand term
	var err error
	if n.Operand != nil {
		operand, err = t.translate(n.Operand)
		if err != nil {
			return term{}, err
		}
	}
	var result term
	node := t.letCase(operand, func(v term) ast.Node {
		result, err = t.caseBranches(n, v)
		return result.node
	})
	result.node = node
	return result, err
}

func (t *translator) letCase(v term, body func(term) ast.Node) ast.Node {
	if v.kind == "" {
		return body(v)
	}
	return t.let(t.node(v), func(x ast.Node) ast.Node { v.node = x; v.eval = nil; v.text = nil; v.parameter = false; return body(v) })
}

func (t *translator) caseBranches(n *sql.CaseExpr, operand term) (term, error) {
	var conditions []ast.Node
	var values []term
	for _, block := range n.Blocks {
		cond, err := t.translate(block.Condition)
		if err != nil {
			return term{}, err
		}
		if n.Operand != nil {
			cond, err = t.operation(sql.EQ, operand, cond)
			if err != nil {
				return term{}, err
			}
		}
		if cond.kind != "boolean" && cond.kind != "null" {
			return term{}, fmt.Errorf("CASE WHEN expects a boolean")
		}
		v, err := t.translate(block.Body)
		if err != nil {
			return term{}, err
		}
		conditions = append(conditions, t.node(cond))
		values = append(values, v)
	}
	fallback := term{kind: "null", node: constant(nil)}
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
	result := t.node(values[len(values)-1])
	for i := len(conditions) - 1; i >= 0; i-- {
		result = choose(binary("==", conditions[i], constant(true)), t.node(values[i]), result)
	}
	return term{kind: kind, node: result}, nil
}

func (t *translator) special(n *sql.Call) (term, error) {
	name := strings.ToLower(n.Name.Name)
	if (name == "try_cast" || name == "__try_cast") && len(n.Args) == 1 {
		if c, ok := n.Args[0].(*sql.CastExpr); ok {
			return t.convert(c, true)
		}
	}
	if (name == "if" || name == "iif") && len(n.Args) == 3 {
		return t.caseExpr(&sql.CaseExpr{Blocks: []*sql.CaseBlock{{Condition: n.Args[0], Body: n.Args[1]}}, ElseExpr: n.Args[2]})
	}
	if name == "nullif" && len(n.Args) == 2 {
		a, err := t.translate(n.Args[0])
		if err != nil {
			return term{}, err
		}
		b, err := t.translate(n.Args[1])
		if err != nil {
			return term{}, err
		}
		node := t.letCase(a, func(x term) ast.Node {
			var eq term
			eq, err = t.operation(sql.EQ, x, b)
			if err != nil {
				return nil
			}
			return choose(binary("==", t.node(eq), constant(true)), constant(nil), x.node)
		})
		return term{kind: a.kind, node: node}, err
	}
	if name == "ifnull" && len(n.Args) == 2 || name == "coalesce" && len(n.Args) >= 2 {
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
		result := t.node(values[0])
		for _, v := range values[1:] {
			result = binary("??", result, t.node(v))
		}
		return term{kind: kind, node: result}, nil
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
		if a.kind != "text" && a.kind != "blob" && a.kind != "scalar" && a.kind != "null" {
			return term{}, fmt.Errorf("length expects text or blob")
		}
		if a.kind == "text" || a.kind == "scalar" {
			return term{kind: "integer", node: t.strict(t.node(a), func(x ast.Node) ast.Node {
				return t.call(func(args ...any) (any, error) {
					s, ok := args[0].(string)
					if !ok {
						return nil, fmt.Errorf("length expects text or blob")
					}
					return simd.RuneCount(s), nil
				}, x)
			})}, nil
		}
		name, kind = "len", "integer"
	case "lower", "upper":
		if a.kind != "text" && a.kind != "scalar" && a.kind != "null" {
			return term{}, fmt.Errorf("%s expects text", name)
		}
		fn := simd.ToLower
		if name == "upper" {
			fn = simd.ToUpper
		}
		return term{kind: "text", node: t.strict(t.node(a), func(x ast.Node) ast.Node {
			// A typed call avoids the VM's variadic argument allocation.
			callee := constant(fn)
			callee.SetType(reflect.TypeOf(fn))
			return &ast.CallNode{Callee: callee, Arguments: []ast.Node{x}}
		})}, nil
	default:
		return term{}, fmt.Errorf("unsupported function %q", name)
	}
	return term{kind: kind, node: t.strict(t.node(a), func(x ast.Node) ast.Node {
		return &ast.BuiltinNode{Name: name, Arguments: []ast.Node{x}}
	})}, nil
}
