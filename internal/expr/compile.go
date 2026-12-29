// Package expr compiles SQL expressions to typed Go evaluators.
package expr

import (
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table/internal/simd"
	sql "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

// Input is a bound SQL leaf. Read, Real and Integer read row values. Env selects the
// single scalar supplied to a column check. Otherwise Value is a constant.
type Input struct {
	Collation Collation
	Kind      string
	Value     any
	Read      func() any
	Text      func() (string, bool) // Borrowed for a predicate only.
	Real      func() (float64, bool)
	Integer   func() (int64, bool)
	Document  func() (gjson.Result, bool)
	Env       bool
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

// Unparen returns the operand inside any surrounding parentheses.
// Keep the original expression for output names and parameter positions.
func Unparen(x sql.Expr) sql.Expr {
	for {
		p, ok := x.(*sql.ParenExpr)
		if !ok {
			return x
		}
		x = p.X
	}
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
	Kind  string
	root  term
	slots int
}

// Numeric returns an unboxed evaluator for numeric SQL row expressions.
// The caller uses the component selected by Kind. Other expressions return nil.
func (p *Program) Numeric() func() (int64, float64, bool, error) {
	if p.root.eval == nil || p.slots != 0 || !numeric(p.Kind) {
		return nil
	}
	f := &frame{}
	return func() (int64, float64, bool, error) {
		v, err := p.root.eval(f)
		if err == nil && v.valid && (math.IsInf(v.f, 0) || math.IsNaN(v.f)) {
			err = fmt.Errorf("non-finite result")
		}
		return v.i, v.f, v.valid, err
	}
}

// Runner returns a reusable, single-goroutine evaluator.
func (p *Program) Runner() func(any) (any, error) {
	f := &frame{slots: make([]any, p.slots)}
	if p.root.eval != nil && p.slots == 0 {
		return func(env any) (any, error) {
			f.env = env
			v, err := p.root.boxed(f)
			f.env = nil
			return result(v, err)
		}
	}
	return func(env any) (value any, err error) {
		f.env = env
		defer func() {
			// A pooled runner must not retain a row or a previous argument.
			f.env = nil
			clear(f.slots)
			if failure := recover(); failure != nil {
				err = fmt.Errorf("evaluate expression: %v", failure)
			}
		}()
		return result(p.root.read(f))
	}
}

// Validate only the final result. Intermediate values can still be used
// by comparisons, even when a real operation overflowed.
func result(v any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	if n, ok := v.(float64); ok && (math.IsNaN(n) || math.IsInf(n, 0)) {
		return nil, fmt.Errorf("non-finite result")
	}
	return v, nil
}

// A bound term is a constant, an unboxed scalar evaluator, or a general
// reader. Parents can use a typed reader directly or call read for any kind.
type term struct {
	kind      string
	collation Collation
	inherited Collation
	parameter bool
	document  func() (gjson.Result, bool)
	value     any
	run       func(*frame) (any, error)
	eval      evaluator
	text      func() (string, bool)
}

type translator struct {
	bind    func(sql.Expr) (Input, error)
	resolve func(sql.Expr) (Input, error)
	slots   int
}

// Compile binds leaves once in source order. The caller supplies only
// columns, placeholders, and specialized native calls such as cosine_distance.
func Compile(x sql.Expr, bind func(sql.Expr) (Input, error)) (*Program, error) {
	return CompileGroup(x, bind, nil)
}

// CompileGroup lets SQL replace grouped expressions and aggregate calls
// with reads of the current group. An empty Input leaves a node unchanged.
func CompileGroup(x sql.Expr, bind, resolve func(sql.Expr) (Input, error)) (*Program, error) {
	t := translator{bind: bind, resolve: resolve}
	v, err := t.translate(x)
	if err != nil {
		return nil, err
	}
	return &Program{Kind: v.kind, root: v, slots: t.slots}, nil
}

// Programs are immutable. Each runner owns the slots for shared operands
// and function arguments, assigned once during translation.
type frame struct {
	env   any
	slots []any
}

func (v term) literal() (any, bool) { return v.value, v.run == nil && v.eval == nil }

func (v *term) read(f *frame) (any, error) {
	switch {
	case v.run != nil:
		return v.run(f)
	case v.eval != nil:
		return v.boxed(f)
	default:
		return v.value, nil
	}
}

// A repeated operand gets one local slot scoped to the branch using it.
type local struct {
	slot  int
	value term
}

func (t *translator) share(v term) (term, local) {
	if _, literal := v.literal(); literal {
		return v, local{}
	}
	i := t.slots
	t.slots++
	return term{kind: v.kind, collation: v.collation, inherited: v.inherited, document: v.document, run: func(f *frame) (any, error) { return f.slots[i], nil }}, local{i, v}
}

func (l local) wrap(body term) term {
	if l.value.kind == "" {
		return body
	}
	return term{kind: body.kind, run: func(f *frame) (any, error) {
		x, err := l.value.read(f)
		if err != nil {
			return nil, err
		}
		f.slots[l.slot] = x
		return body.read(f)
	}}
}

// Aggregate modifiers belong to the group binder. They also prevent
// treating two calls with identical arguments as the same scalar.
func plainCall(n *sql.Call) bool {
	return n.Schema == nil && n.Filter == nil && n.Over == nil && !n.Distinct.IsValid() && !n.All.IsValid() && !n.Star.IsValid()
}

func (t *translator) translate(x sql.Expr) (term, error) {
	if t.resolve != nil {
		in, err := t.resolve(x)
		if err != nil {
			return term{}, err
		}
		if in.Read != nil {
			return term{kind: in.Kind, inherited: in.Collation, run: func(*frame) (any, error) { return in.Read(), nil }}, nil
		}
	}
	switch n := x.(type) {
	case *sql.CollateExpr:
		v, err := t.translate(n.X)
		if err != nil {
			return term{}, err
		}
		v.collation, err = ParseCollation(n.Collation.Name.Name)
		return v, err
	case *sql.CastExpr:
		return t.convert(n, false)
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
		x, not := a, n.Op == sql.NOTNULL
		return term{kind: kindBoolean, run: func(f *frame) (any, error) {
			v, err := x.read(f)
			return (v == nil) != not, err
		}}, nil
	case *sql.UnaryExpr:
		if _, literal := n.X.(*sql.NumberLit); literal && (n.Op == sql.PLUS || n.Op == sql.MINUS) {
			break // Parse the sign with the magnitude, including MinInt64.
		}
		a, err := t.translate(n.X)
		if err != nil {
			return term{}, err
		}
		switch {
		case n.Op == sql.BITNOT:
			if !a.accepts(kindInteger) {
				return term{}, fmt.Errorf("bitwise NOT requires integer")
			}
			return mathOp(sql.MINUS, term{kind: "integer", value: int64(-1)}, a, false)
		case n.Op == sql.NOT:
			if !a.boolean() {
				return term{}, fmt.Errorf("NOT requires a boolean")
			}
			return logic(sql.OR, true, a), nil
		case n.Op == sql.PLUS && numeric(a.kind):
			return a, nil
		case n.Op == sql.MINUS && numeric(a.kind):
			return mathOp(sql.MINUS, term{kind: "integer", value: int64(0)}, a, false)
		default:
			return term{}, fmt.Errorf("unsupported unary %s on %s", n.Op, a.kind)
		}
	case *sql.Call:
		if !plainCall(n) {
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
			return term{kind: in.Kind, eval: func(f *frame) (scalar, error) {
				return number(f.env), nil
			}}, nil
		case in.Env:
			return term{kind: in.Kind, run: func(f *frame) (any, error) { return f.env, nil }}, nil
		case in.Real != nil:
			read := in.Real
			return term{kind: in.Kind, eval: func(*frame) (scalar, error) { n, ok := read(); return scalar{f: n, valid: ok}, nil }}, nil
		case in.Integer != nil:
			read := in.Integer
			_, param := x.(*sql.BindExpr)
			return term{kind: in.Kind, parameter: param, eval: func(*frame) (scalar, error) { n, ok := read(); return scalar{i: n, valid: ok}, nil }}, nil
		case in.Read != nil:
			return term{kind: in.Kind, inherited: in.Collation, text: in.Text, document: in.Document, run: func(*frame) (any, error) { return in.Read(), nil }}, nil
		default:
			return term{kind: in.Kind, value: in.Value}, nil
		}
	}
	value, err := Literal(x)
	if err != nil {
		return term{}, err
	}
	in, err := Constant(value)
	return term{kind: in.Kind, value: value}, err
}

func (t *translator) when(operand term, condition sql.Expr) (term, error) {
	c, err := t.translate(condition)
	switch {
	case err != nil:
		return term{}, err
	case operand.kind != "":
		return comparison(sql.EQ, operand, c, false)
	case !c.boolean():
		return term{}, fmt.Errorf("CASE WHEN expects a boolean")
	default:
		return c, nil
	}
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
	operand, binding := t.share(operand)
	last := len(n.Blocks)
	arms := make([]term, 2*last+1)
	conditions, values := arms[:last], arms[last:]
	for i, block := range n.Blocks {
		conditions[i], err = t.when(operand, block.Condition)
		if err != nil {
			return term{}, err
		}
		values[i], err = t.translate(block.Body)
		if err != nil {
			return term{}, err
		}
	}
	values[last] = term{kind: kindNull}
	if n.ElseExpr != nil {
		values[last], err = t.translate(n.ElseExpr)
		if err != nil {
			return term{}, err
		}
	}
	return binding.choice(conditions, values)
}

// Keep CASE and COALESCE branches lazy. Mixed output types would make
// ordering ambiguous, so resolve one non-null result type before execution.
func (l local) choice(conditions, values []term) (term, error) {
	kind := "null"
	for _, v := range values {
		if v.kind == kindScalar {
			kind = kindScalar
			break
		}
		if kind == "null" || v.kind == "number" {
			kind = v.kind
		}
	}
	for i, v := range values {
		converted, err := coerce(kind, v)
		if err != nil {
			return term{}, err
		}
		values[i] = converted
	}
	// Shared operands already live in boxed frame slots.
	if l.value.kind == "" && (numeric(kind) || kind == kindBoolean) {
		return term{kind: kind, eval: choose(conditions, values, (*term).readScalar, func(v scalar) bool { return v.valid })}, nil
	}
	run := choose(conditions, values, (*term).read, func(v any) bool { return v != nil })
	return l.wrap(term{kind: kind, run: run}), nil
}

// CASE selects the first true arm or the trailing ELSE. COALESCE has
// no conditions and stops at the first non-null value.
func choose[T any](conditions, values []term, read func(*term, *frame) (T, error), valid func(T) bool) func(*frame) (T, error) {
	return func(f *frame) (T, error) {
		for i := range conditions {
			match, err := conditions[i].readScalar(f)
			if err != nil {
				var zero T
				return zero, err
			}
			if match.valid && match.truth {
				return read(&values[i], f)
			}
		}
		for i := len(conditions); i < len(values)-1; i++ {
			v, err := read(&values[i], f)
			if err != nil || valid(v) {
				return v, err
			}
		}
		return read(&values[len(values)-1], f)
	}
}

func (t *translator) special(n *sql.Call) (term, error) {
	name := strings.ToLower(n.Name.Name)
	switch name {
	case "if", "iif":
		return t.caseExpr(&sql.CaseExpr{Blocks: []*sql.CaseBlock{{Condition: n.Args[0], Body: n.Args[1]}}, ElseExpr: n.Args[2]})
	case "try_cast", "__try_cast":
		if c, ok := n.Args[0].(*sql.CastExpr); ok {
			return t.convert(c, true)
		}
	}
	if _, err := t.translate(n.Args[0]); err != nil {
		return term{}, err
	}
	return term{}, fmt.Errorf("unsupported function %q", name)
}

func (t *translator) nullable(name string, values []term) (term, error) {
	if name == "nullif" {
		x, binding := t.share(values[0])
		eq, err := comparison(sql.EQ, x, values[1], false)
		if err != nil {
			return term{}, err
		}
		values[0], values[1] = term{kind: kindNull}, x
		return binding.choice([]term{eq}, values)
	}
	return local{}.choice(nil, values)
}

func (t *translator) length(_ string, args []term) (term, error) {
	switch args[0].kind {
	case kindText, kindScalar, "blob", kindNull:
		return t.invoke(kindInteger, args, func(a []any) (any, error) {
			switch v := a[0].(type) {
			case string:
				return int64(simd.RuneCount(v)), nil
			case []byte:
				return int64(len(v)), nil
			default:
				return nil, fmt.Errorf("length expects text or blob")
			}
		}), nil
	default:
		return term{}, fmt.Errorf("length expects text or blob")
	}
}

func (t *translator) changeCase(name string, args []term) (term, error) {
	a := args[0]
	if a.kind != kindText && a.kind != kindScalar && a.kind != kindNull {
		return term{}, fmt.Errorf("%s expects text", name)
	}
	fn := simd.ToLower
	if name == "upper" {
		fn = simd.ToUpper
	}
	return t.invoke(kindText, args, func(a []any) (any, error) {
		s, ok := a[0].(string)
		if !ok {
			return nil, fmt.Errorf("%s expects text", name)
		}
		return fn(s), nil
	}), nil
}
