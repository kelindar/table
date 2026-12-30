package expr

import (
	"fmt"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/search"
	sql "github.com/rqlite/sql"
)

const (
	kindScalar = "scalar"
	kindDate   = "date"
	kindBlob   = "blob"
	kindJSON   = "json"
)

func numeric(k string) bool { return k == kindInteger || k == kindNumber }

func (v term) boolean() bool { return v.accepts(kindBoolean) }

// AND stops on false, OR on true. Without a decisive value, any NULL
// makes the result unknown. Keep long IN lists flat and apply NOT last.
func logic(op sql.Token, negate bool, terms ...term) term {
	if len(terms) == 1 && !negate {
		return terms[0]
	}
	decisive := op == sql.OR
	return term{kind: kindBoolean, eval: func(f *frame) (scalar, error) {
		known := true
		for i := range terms {
			v, err := terms[i].readScalar(f)
			if err != nil {
				return scalar{}, err
			}
			if !v.valid {
				known = false
				continue
			}
			if v.truth == decisive {
				return scalar{truth: decisive != negate, valid: true}, nil
			}
		}
		return scalar{truth: decisive == negate, valid: known}, nil
	}}
}

func (v *term) readScalar(f *frame) (scalar, error) {
	if v.eval != nil {
		return v.eval(f)
	}
	x := v.value
	var err error
	if v.run != nil {
		x, err = v.run(f)
	}
	if b, ok := x.(bool); ok {
		return scalar{valid: true, truth: b}, err
	}
	return number(x), err
}

func (t *translator) binary(n *sql.BinaryExpr) (term, error) {
	if row, ok := n.X.(*sql.ExprList); ok {
		return t.rows(n.Op, row, n.Y)
	}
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
		v, _ := esc.literal()
		escape, ok := v.(string)
		if !ok || esc.kind != kindText || len([]rune(escape)) != 1 {
			return term{}, fmt.Errorf("ESCAPE requires a single character")
		}
		return t.like(n.Op, a, pattern, escape)
	}
	switch n.Op {
	case sql.IN, sql.NOTIN:
		list, ok := n.Y.(*sql.ExprList)
		if !ok {
			return term{}, fmt.Errorf("expected nonempty IN list")
		}
		return t.inList(a, list.Exprs, n.Op == sql.NOTIN)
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
			return term{kind: kindBoolean, eval: eval}, nil
		}
		v, binding := t.share(a)
		left, err := comparison(sql.GE, v, lo, false)
		if err != nil {
			return term{}, err
		}
		right, err := comparison(sql.LE, v, hi, false)
		if err != nil {
			return term{}, err
		}
		result := logic(sql.AND, n.Op == sql.NOTBETWEEN, left, right)
		return binding.wrap(result), nil
	}
	// Bind identical numeric subtrees once. Positional arguments and
	// native vector calls are deliberately excluded by sameNumeric.
	_, literal := a.literal()
	reuse := !literal && (numeric(a.kind) || a.kind == kindScalar) && sameNumeric(n.X, n.Y)
	b := a
	if !reuse {
		b, err = t.translate(n.Y)
		if err != nil {
			return term{}, err
		}
	}
	return t.operation(n.Op, a, b, reuse)
}

func coerce(kind string, b term) (term, error) {
	if b.kind == kindNull || kind == kindNull || kind == b.kind || kind == kindScalar || b.kind == kindScalar {
		return b, nil
	}
	if b.parameter && b.kind == kindInteger && kind == kindNumber {
		read := b.eval
		return term{kind: kindNumber, eval: func(f *frame) (scalar, error) {
			v, err := read(f)
			v.f = float64(v.i)
			return v, err
		}}, nil
	}
	if c, ok := b.literal(); ok {
		switch {
		case kind == kindNumber && b.kind == kindInteger:
			i, ok := c.(int64)
			if ok && codec.ExactReal(i) {
				return term{kind: kind, value: float64(i)}, nil
			}
		case kind == kindDate && b.kind == kindText:
			text, ok := c.(string)
			date, err := time.Parse(time.RFC3339Nano, text)
			if ok && err == nil && time.Unix(0, date.UnixNano()).Equal(date) {
				return term{kind: kind, value: date.UTC()}, nil
			}
		}
	}
	return term{}, fmt.Errorf("incompatible types %s and %s", kind, b.kind)
}

// Compatible reports whether scalar operands can be compared without coercion.
func Compatible(a, b string) bool { return a == b || numeric(a) && numeric(b) }

func comparisonOperand(a, b term) (term, error) {
	switch a.kind {
	case "vector", kindJSON, kindBlob:
		return term{}, fmt.Errorf("unsupported comparison for %s", a.kind)
	}
	if Compatible(a.kind, b.kind) {
		return b, nil
	}
	return coerce(a.kind, b)
}

func (t *translator) operation(op sql.Token, a, b term, reuse bool) (term, error) {
	switch op {
	case sql.JSON_EXTRACT_JSON:
		return t.extract("->", kindJSON, []term{a, b}), nil
	case sql.JSON_EXTRACT_SQL:
		return t.extract("->>", kindScalar, []term{a, b}), nil
	case sql.AND, sql.OR:
		if !a.boolean() || !b.boolean() {
			return term{}, fmt.Errorf("%s expects booleans", op)
		}
		return logic(op, false, a, b), nil
	case sql.IS, sql.ISNOT, sql.ISDISTINCT, sql.ISNOTDISTINCT:
		return t.identity(op, a, b)
	case sql.LIKE, sql.NOTLIKE, sql.MATCH, sql.NOTMATCH, sql.GLOB, sql.NOTGLOB, sql.REGEXP, sql.NOTREGEXP:
		return t.like(op, a, b, "")
	case sql.BITAND, sql.BITOR, sql.LSHIFT, sql.RSHIFT, sql.PLUS, sql.MINUS, sql.STAR, sql.SLASH, sql.REM:
		return mathOp(op, a, b, reuse)
	case sql.CONCAT:
		return t.concat(a, b)
	case sql.EQ, sql.NE, sql.GE, sql.GT, sql.LE, sql.LT:
		return comparison(op, a, b, reuse)
	}
	return term{}, fmt.Errorf("unsupported SQL operator %s", op)
}

func comparison(op sql.Token, a, b term, reuse bool) (term, error) {
	b, err := comparisonOperand(a, b)
	if err != nil {
		return term{}, err
	}
	if op == rowPrefix {
		step := fuse(op, "ordering", a, b, false)
		if step == nil {
			step = compareStep(op, a, b, false)
		}
		return term{kind: kindInteger, eval: step}, nil
	}
	return combine(op, kindBoolean, a, b, reuse), nil
}

func (t *translator) concat(a, b term) (term, error) {
	if a.kind == kindNull || b.kind == kindNull {
		return term{kind: kindNull, value: nil}, nil
	}
	if a.kind != kindText || b.kind != kindText {
		return term{}, fmt.Errorf("concatenation requires text")
	}
	return boxedOp(sql.CONCAT, kindText, a, b, false), nil
}

func mathOp(op sql.Token, a, b term, reuse bool) (term, error) {
	switch op {
	case sql.BITAND, sql.BITOR, sql.LSHIFT, sql.RSHIFT:
		if !a.accepts(kindInteger) || !b.accepts(kindInteger) {
			return term{}, fmt.Errorf("bitwise operators require integers")
		}
		return combine(op, kindInteger, a, b, reuse), nil
	}
	switch {
	case dynamicPair(a, b):
		return boxedOp(op, kindScalar, a, b, reuse), nil
	case !a.arithmetic() || !b.arithmetic():
		return term{}, fmt.Errorf("%s requires numeric values", op)
	case a.accepts(kindInteger) && b.accepts(kindInteger) && op != sql.SLASH:
		return combine(op, kindInteger, a, b, reuse), nil
	case op == sql.REM:
		return term{}, fmt.Errorf("remainder requires integers")
	default:
		return combine(op, kindNumber, a, b, reuse), nil
	}
}

func dynamicPair(a, b term) bool        { return a.kind == kindScalar || b.kind == kindScalar }
func (v term) accepts(kind string) bool { return v.kind == kind || v.kind == kindNull }
func (v term) arithmetic() bool         { return numeric(v.kind) || v.kind == kindNull }

func combine(op sql.Token, kind string, a, b term, reuse bool) term {
	v := term{kind: kind, eval: fuse(op, kind, a, b, reuse)}
	if v.eval == nil {
		if kind == kindBoolean {
			return term{kind: kind, eval: compareStep(op, a, b, false)}
		}
		return boxedOp(op, kind, a, b, reuse)
	}
	if a.eval == nil && b.eval == nil && a.run == nil && b.run == nil {
		if x, err := v.boxed(nil); err == nil && x != nil {
			return term{kind: kind, value: x}
		}
	}
	return v
}

func boxedOp(op sql.Token, kind string, a, b term, reuse bool) term {
	return term{kind: kind, run: func(f *frame) (any, error) {
		x, err := a.read(f)
		// Dynamic operations evaluate both operands even after a NULL.
		if err != nil || x == nil && kind != kindScalar {
			return nil, err
		}
		y := x
		if !reuse {
			y, err = b.read(f)
		}
		if err != nil || x == nil || y == nil {
			return nil, err
		}
		if kind != kindText {
			return arithmetic(op, x, y)
		}
		left, ok := x.(string)
		right, valid := y.(string)
		if !ok || !valid {
			return nil, fmt.Errorf("concatenation requires text")
		}
		return left + right, nil
	}}
}

func (t *translator) like(op sql.Token, a, b term, escape string) (term, error) {
	if a.kind == kindNull || b.kind == kindNull {
		return term{kind: kindBoolean, value: nil}, nil
	}
	v, _ := b.literal()
	pattern, ok := v.(string)
	if !ok || (a.kind != kindText && a.kind != kindScalar) || b.kind != kindText {
		return term{}, fmt.Errorf("%s requires text and a constant pattern", op)
	}
	var match func(string) bool
	var err error
	switch op {
	case sql.MATCH, sql.NOTMATCH:
		match, err = search.Text(pattern)
	case sql.GLOB, sql.NOTGLOB:
		match, err = search.Glob(pattern)
	case sql.REGEXP, sql.NOTREGEXP:
		match, err = search.Regexp(pattern)
	default:
		match, err = search.Pattern(pattern, escape, a.fold(&b))
	}
	if err != nil {
		return term{}, err
	}
	negate := op == sql.NOTLIKE || op == sql.NOTGLOB || op == sql.NOTMATCH || op == sql.NOTREGEXP
	if read := a.text; read != nil {
		return term{kind: kindBoolean, eval: func(*frame) (scalar, error) {
			text, ok := read()
			return scalar{truth: ok && match(text) != negate, valid: ok}, nil
		}}, nil
	}
	return term{kind: kindBoolean, run: func(f *frame) (any, error) {
		v, err := a.read(f)
		if err != nil || v == nil {
			return nil, err
		}
		text, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("LIKE expects text")
		}
		return match(text) != negate, nil
	}}, nil
}
