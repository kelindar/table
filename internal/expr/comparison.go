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
			eq, err := compareValues(sql.EQ, x, y, a.fold(b))
			if err != nil || eq == true {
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
func contains[T comparable](a term, items []term) (func(T) bool, bool, error) {
	var small []T
	var large map[T]struct{}
	if len(items) < 8 {
		small = make([]T, 0, len(items))
	} else {
		large = make(map[T]struct{}, len(items))
	}
	missing := false
	for _, v := range items {
		if v.value == nil {
			missing = true
			continue
		}
		key, ok := a.listKey(v.value).(T)
		if !ok {
			return nil, false, fmt.Errorf("invalid %s IN element %T", a.kind, v.value)
		}
		if large == nil {
			small = append(small, key)
		} else {
			large[key] = struct{}{}
		}
	}
	if large == nil {
		return func(x T) bool { return slices.Contains(small, x) }, missing, nil
	}
	return func(x T) bool { _, ok := large[x]; return ok }, missing, nil
}

func membership[T comparable](a term, items []term, negate bool, read func(*frame) (T, bool, error)) (term, error) {
	has, missing, err := contains[T](a, items)
	if err != nil {
		return term{}, err
	}
	return term{kind: kindBoolean, eval: func(f *frame) (scalar, error) {
		v, ok, err := read(f)
		if err != nil || !ok {
			return scalar{}, err
		}
		found := has(v)
		return scalar{truth: found != negate, valid: found || !missing}, nil
	}}, nil
}

func (t *translator) identity(op sql.Token, a, b term) (term, error) {
	if b.kind == kindBoolean && numeric(a.kind) {
		if _, ok := b.literal(); ok {
			truth, err := t.operation(sql.NE, a, term{kind: kindInteger, value: int64(0)})
			if err != nil {
				return term{}, err
			}
			a = truth
		}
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
	nocase := a.fold(&b)
	return term{kind: kindBoolean, run: func(f *frame) (any, error) {
		x, err := a.read(f)
		if err != nil {
			return nil, err
		}
		y, err := b.read(f)
		if err != nil {
			return nil, err
		}
		if x == nil || y == nil {
			return (x == nil && y == nil) == (op == sql.EQ), nil
		}
		return compareValues(op, x, y, nocase)
	}}, nil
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

func compareValues(op sql.Token, x, y any, nocase bool) (any, error) {
	if c, ok := valueOrder(x, y, nocase); ok {
		return Compare(op, c, 0), nil
	}
	return compareUnlike(op, x, y)
}

func compareUnlike(op sql.Token, x, y any) (any, error) {
	if op == sql.EQ || op == sql.NE {
		if reflect.TypeOf(x) != reflect.TypeOf(y) || reflect.ValueOf(x).Comparable() {
			return (x == y) == (op == sql.EQ), nil
		}
	}
	_, xs := x.(string)
	_, ys := y.(string)
	if xs != ys {
		return xs == (op == sql.GT || op == sql.GE), nil
	}
	return nil, fmt.Errorf("incompatible comparison %T and %T", x, y)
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
		matches := make([]term, len(r.Exprs))
		for i, arg := range r.Exprs {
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
			matches[i] = eq
		}
		return logic(sql.OR, op == sql.NOTIN, matches...), nil
	}
	if err := bind(r, parts[n:]); err != nil {
		return term{}, err
	}
	return t.rowComparison(op, parts, n)
}

func (t *translator) rowComparison(op sql.Token, parts []term, n int) (term, error) {
	if op == sql.EQ || op == sql.NE {
		matches := make([]term, n)
		for i := range n {
			eq, err := t.operation(sql.EQ, parts[i], parts[i+n])
			if err != nil {
				return term{}, err
			}
			matches[i] = eq
		}
		return logic(sql.AND, op == sql.NE, matches...), nil
	}
	if op != sql.LT && op != sql.GT && op != sql.LE && op != sql.GE {
		return term{}, fmt.Errorf("invalid row comparison")
	}
	if eval := rowOrder(op, parts[:n], parts[n:]); eval != nil {
		return term{kind: kindBoolean, eval: eval}, nil
	}
	// A mixed row can contain dates, dynamic JSON values and collations.
	// Coerce each pair once, then walk the row until a pair decides it.
	last, err := t.comparison(op, parts[n-1], parts[2*n-1])
	if err != nil {
		return term{}, err
	}
	left, right := parts[:n-1], parts[n:2*n-1]
	for i := range left {
		b, err := comparisonOperand(left[i], right[i])
		if err != nil {
			return term{}, err
		}
		right[i] = b
	}
	return term{kind: kindBoolean, run: func(f *frame) (any, error) {
		for i := range left {
			a, b := &left[i], &right[i]
			x, err := a.read(f)
			if err != nil {
				return nil, err
			}
			y, err := b.read(f)
			if err != nil || x == nil || y == nil {
				return nil, err
			}
			c, ok := valueOrder(x, y, a.fold(b))
			if !ok {
				return compareUnlike(op, x, y)
			}
			if c != 0 {
				return Compare(op, c, 0), nil
			}
		}
		return last.read(f)
	}}, nil
}

// Direct keyset filters avoid boxing the sort key or reading later
// columns when an earlier key has already decided the comparison.
func rowOrder(op sql.Token, left, right []term) evaluator {
	steps := make([]evaluator, len(left))
	for i, x := range left {
		y := right[i]
		if x.text == nil || x.fold(&y) || y.kind != kindText {
			steps[i] = fuse(op, "ordering", x, y, false)
			if steps[i] == nil {
				return nil
			}
			continue
		}
		read := y.text
		if c, ok := y.literal(); ok {
			text, valid := c.(string)
			read = func() (string, bool) { return text, valid }
		}
		if read == nil {
			return nil
		}
		steps[i] = func(*frame) (scalar, error) {
			a, ok := x.text()
			b, valid := read()
			return scalar{i: int64(strings.Compare(a, b)), valid: ok && valid}, nil
		}
	}
	return func(f *frame) (scalar, error) {
		for _, step := range steps {
			v, err := step(f)
			if err != nil || !v.valid {
				return scalar{}, err
			}
			if v.i != 0 {
				return scalar{truth: Compare(op, v.i, 0), valid: true}, nil
			}
		}
		return scalar{truth: op == sql.LE || op == sql.GE, valid: true}, nil
	}
}
