package expr

import (
	"bytes"
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	sql "github.com/rqlite/sql"
)

// Collation distinguishes an explicit BINARY from the default, which
// yields to an explicit collation on the right side of a comparison.
type Collation uint8

// Binary compares bytes. NoCase compares lowercase text.
const (
	Binary Collation = iota + 1
	NoCase
)

// ParseCollation resolves a SQL COLLATE name.
func ParseCollation(name string) (Collation, error) {
	switch strings.ToLower(name) {
	case "binary":
		return Binary, nil
	case "nocase":
		return NoCase, nil
	default:
		return 0, fmt.Errorf("unsupported collation %q", name)
	}
}

func (a *term) fold(b *term) bool {
	return cmp.Or(a.collation, b.collation, a.inherited, b.inherited) == NoCase
}

// Bind all arguments in source order. Constant lists share a lookup across rows.
func (t *translator) inList(a term, list []sql.Expr, negate bool) (term, error) {
	if len(list) == 0 {
		return term{kind: kindBoolean, value: negate}, nil
	}
	switch a.kind {
	case kindJSON, kindBlob, "vector":
		return term{}, fmt.Errorf("unsupported IN operand %s", a.kind)
	}
	items := make([]term, len(list))
	dynamic := false
	for i, x := range list {
		v, err := t.translate(x)
		if err != nil {
			return term{}, err
		}
		// A mixed numeric list still supports direct lookup if the
		// literals convert exactly. Otherwise compare each value as given.
		item, err := coerce(a.kind, v)
		if err != nil && !Compatible(a.kind, v.kind) {
			return term{}, err
		}
		_, literal := item.literal()
		if err != nil || !literal {
			item, dynamic = v, true
		} else if dynamicPair(a, v) || a.collation == 0 && (v.collation != 0 || v.inherited != 0) {
			dynamic = true
		}
		items[i] = item
	}
	switch {
	case a.kind == kindNull:
		return term{kind: kindBoolean}, nil
	case dynamic:
		return dynamicList(a, items, negate), nil
	case a.eval != nil && a.kind == kindInteger:
		return membership(a, items, negate, func(f *frame) (int64, bool, error) {
			x, err := a.eval(f)
			return x.i, x.valid, err
		})
	case a.eval != nil && a.kind == kindNumber:
		return membership(a, items, negate, func(f *frame) (float64, bool, error) {
			x, err := a.eval(f)
			return x.f, x.valid, err
		})
	case a.text != nil:
		return membership(a, items, negate, func(*frame) (string, bool, error) {
			text, ok := a.text()
			if cmp.Or(a.collation, a.inherited) == NoCase {
				text = strings.ToLower(text)
			}
			return text, ok, nil
		})
	}
	return membership(a, items, negate, func(f *frame) (any, bool, error) {
		key, err := a.read(f)
		return a.listKey(key), key != nil, err
	})
}

// Compare dynamic entries in source order. NULL only decides the result
// after the last entry, since a later match can still make IN true.
func dynamicList(a term, items []term, negate bool) term {
	return term{kind: kindBoolean, eval: func(f *frame) (scalar, error) {
		x, err := a.read(f)
		if err != nil || x == nil {
			return scalar{}, err
		}
		known := true
		for i := range items {
			b := &items[i]
			y, err := b.read(f)
			switch {
			case err != nil:
				return scalar{}, err
			case y == nil:
				known = false
				continue
			}
			c, err := ordered(x, y, a.fold(b), true)
			if err != nil || c == 0 {
				return scalar{truth: !negate, valid: true}, err
			}
		}
		return scalar{truth: negate, valid: known}, nil
	}}
}

// IN uses SQL equality for both sides of the lookup. Timestamp keys
// represent the same instant independently of their original location.
func (a *term) listKey(v any) any {
	switch x := v.(type) {
	case time.Time:
		return x.UTC()
	case string:
		if cmp.Or(a.collation, a.inherited) == NoCase {
			return strings.ToLower(x)
		}
	}
	return v
}

// The list was coerced to the operand type during binding. Keep probes
// unboxed and avoid allocating a map for short lists.
func membership[T comparable](a term, items []term, negate bool, read func(*frame) (T, bool, error)) (term, error) {
	var small []T
	var large map[T]struct{}
	if len(items) < 8 {
		small = make([]T, 0, len(items))
	} else {
		large = make(map[T]struct{}, len(items))
	}
	missing := false
	for _, v := range items {
		switch key, ok := a.listKey(v.value).(T); {
		case v.value == nil:
			missing = true
		case !ok:
			return term{}, fmt.Errorf("invalid %s IN element %T", a.kind, v.value)
		case large == nil:
			small = append(small, key)
		default:
			large[key] = struct{}{}
		}
	}
	return term{kind: kindBoolean, eval: func(f *frame) (scalar, error) {
		v, ok, err := read(f)
		if err != nil || !ok {
			return scalar{}, err
		}
		var found bool
		if large == nil {
			found = slices.Contains(small, v)
		} else {
			_, found = large[v]
		}
		return scalar{truth: found != negate, valid: found || !missing}, nil
	}}, nil
}

func (t *translator) identity(op sql.Token, a, b term) (term, error) {
	// IS TRUE and IS FALSE test numeric truth rather than equality to 1 or 0.
	if _, literal := b.literal(); literal && b.kind == kindBoolean && numeric(a.kind) {
		a = combine(sql.NE, kindBoolean, a, term{kind: kindInteger, value: int64(0)}, false)
	}
	if a.kind != kindNull && b.kind != kindNull {
		var err error
		b, err = comparisonOperand(a, b)
		if err != nil {
			return term{}, err
		}
	}
	if op == sql.ISNOT || op == sql.ISDISTINCT {
		op = sql.NE
	} else {
		op = sql.EQ
	}
	return term{kind: kindBoolean, eval: compareStep(op, a, b, true)}, nil
}

// Resolve mixed numeric types without rounding the integer. A false
// result leaves NULL and unrelated storage classes to the caller.
func valueOrder(x, y any, nocase bool) (int, bool) {
	switch v := x.(type) {
	case string:
		b, ok := y.(string)
		if nocase {
			return CompareNoCase(v, b), ok
		}
		return strings.Compare(v, b), ok
	case int64:
		if b, ok := y.(int64); ok {
			return cmp.Compare(v, b), true
		}
		b, ok := y.(float64)
		return CompareReal(v, b), ok
	case float64:
		if b, ok := y.(float64); ok {
			return cmp.Compare(v, b), true
		}
		b, ok := y.(int64)
		return -CompareReal(b, v), ok
	case bool:
		b, ok := y.(bool)
		if v == b {
			return 0, ok
		}
		if v {
			return 1, ok
		}
		return -1, ok
	case time.Time:
		b, ok := y.(time.Time)
		return v.Compare(b), ok
	case []byte:
		b, ok := y.([]byte)
		return bytes.Compare(v, b), ok
	}
	return 0, false
}

// Match tests a bound column against a compatible, non-NULL constant.
func Match(op sql.Token, x, y any) bool {
	c, ok := valueOrder(x, y, false)
	return ok && Compare(op, c, 0)
}

// CompareNoCase orders strings by their Unicode lowercase spelling.
// Stop at the first difference without allocating folded sort keys.
func CompareNoCase(a, b string) int {
	if a == b {
		return 0
	}
	for _, x := range a {
		if len(b) == 0 {
			return 1
		}
		y, n := utf8.DecodeRuneInString(b)
		b = b[n:]
		if x != y {
			if c := cmp.Compare(unicode.ToLower(x), unicode.ToLower(y)); c != 0 {
				return c
			}
		}
	}
	return cmp.Compare(0, len(b))
}

// Different storage classes compare unequal. For ordering only text has a
// defined position relative to other classes.
func ordered(x, y any, fold, equality bool) (int, error) {
	if c, ok := valueOrder(x, y, fold); ok {
		return c, nil
	}
	if equality && (reflect.TypeOf(x) != reflect.TypeOf(y) || reflect.ValueOf(x).Comparable()) {
		if x == y {
			return 0, nil
		}
		return 1, nil
	}
	_, xs := x.(string)
	_, ys := y.(string)
	switch {
	case xs == ys:
		return 0, fmt.Errorf("incompatible comparison %T and %T", x, y)
	case xs:
		return 1, nil
	default:
		return -1, nil
	}
}

// A prefix returns the ordering itself. The final column applies the SQL operator.
const rowPrefix sql.Token = 0

// Rows compare lexicographically. A NULL before the first difference
// makes an ordering unknown. Equality can still be disproved by a later pair.
func (t *translator) rows(op sql.Token, left *sql.ExprList, right sql.Expr) (term, error) {
	r, ok := right.(*sql.ExprList)
	if !ok || len(left.Exprs) < 2 {
		return term{}, fmt.Errorf("expected equal row widths")
	}
	lhs := make([]term, len(left.Exprs))
	for i, x := range left.Exprs {
		v, err := t.translate(x)
		if err != nil {
			return term{}, err
		}
		lhs[i] = v
	}
	if op != sql.IN && op != sql.NOTIN {
		return t.rowComparison(op, lhs, r)
	}
	matches := make([]term, len(r.Exprs))
	for i, arg := range r.Exprs {
		row, ok := arg.(*sql.ExprList)
		if !ok {
			return term{}, fmt.Errorf("expected row in IN list")
		}
		var err error
		if matches[i], err = t.rowComparison(sql.EQ, lhs, row); err != nil {
			return term{}, err
		}
	}
	return logic(sql.OR, op == sql.NOTIN, matches...), nil
}

func (t *translator) rowComparison(op sql.Token, lhs []term, rhs *sql.ExprList) (term, error) {
	if len(rhs.Exprs) != len(lhs) {
		return term{}, fmt.Errorf("expected equal row widths")
	}
	prefix, final := rowPrefix, op
	if op == sql.EQ || op == sql.NE {
		prefix, final = sql.EQ, sql.EQ
	} else if !slices.Contains([]sql.Token{sql.LT, sql.GT, sql.LE, sql.GE}, op) {
		return term{}, fmt.Errorf("invalid row comparison")
	}
	steps := make([]term, len(lhs))
	for i, x := range rhs.Exprs {
		v, err := t.translate(x)
		if err != nil {
			return term{}, err
		}
		test := prefix
		if i == len(lhs)-1 {
			test = final
		}
		steps[i], err = comparison(test, lhs[i], v, false)
		if err != nil {
			return term{}, err
		}
	}
	if prefix == sql.EQ {
		return logic(sql.AND, op == sql.NE, steps...), nil
	}
	return rowOrder(op, steps), nil
}

func rowOrder(op sql.Token, steps []term) term {
	last := len(steps) - 1
	return term{kind: kindBoolean, eval: func(f *frame) (scalar, error) {
		for i := range last {
			v, err := steps[i].eval(f)
			if err != nil || !v.valid {
				return scalar{}, err
			}
			if v.i != 0 {
				return scalar{truth: Compare(op, v.i, 0), valid: true}, nil
			}
		}
		return steps[last].readScalar(f)
	}}
}

// Row ordering needs a three-way result. Scalar comparisons use the same
// readers but apply an operator, with IS treating NULL as a comparable value.
func compareStep(op sql.Token, a, b term, identity bool) evaluator {
	fold := a.fold(&b)
	if left, right := a.textReader(), b.textReader(); left != nil && right != nil {
		return textStep(op, left, right, fold, identity)
	}
	return func(f *frame) (scalar, error) {
		x, err := a.read(f)
		if err != nil || op != rowPrefix && !identity && x == nil {
			return scalar{}, err
		}
		y, err := b.read(f)
		if err != nil || x == nil || y == nil {
			return scalar{truth: (x == nil && y == nil) == (op == sql.EQ), valid: identity}, err
		}
		c, err := ordered(x, y, fold, op == sql.EQ || op == sql.NE)
		return comparisonResult(op, c), err
	}
}

func textStep(op sql.Token, left, right func() (string, bool), fold, identity bool) evaluator {
	compare := strings.Compare
	if fold {
		compare = CompareNoCase
	}
	return func(*frame) (scalar, error) {
		x, ok := left()
		if !ok && !identity {
			return scalar{}, nil
		}
		y, valid := right()
		if !ok || !valid {
			return scalar{truth: (ok == valid) == (op == sql.EQ), valid: identity}, nil
		}
		return comparisonResult(op, compare(x, y)), nil
	}
}

func comparisonResult(op sql.Token, c int) scalar {
	if op == rowPrefix {
		return scalar{i: int64(c), valid: true}
	}
	return scalar{truth: Compare(op, c, 0), valid: true}
}

func (a *term) textReader() func() (string, bool) {
	if s, ok := a.value.(string); ok && a.kind == kindText {
		return func() (string, bool) { return s, true }
	}
	return a.text
}
