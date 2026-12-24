package expr

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/expr-lang/expr/ast"
	"github.com/kelindar/table/internal/simd"
)

func bindConcat(t *translator, name string, args []term) (term, error) {
	n := len(args)
	nodes := make([]ast.Node, n)
	for i, v := range args {
		nodes[i] = t.node(v)
	}
	return term{kind: "text", node: t.call(func(a ...any) (any, error) {
		sep := ""
		if name == "concat_ws" {
			if a[0] == nil {
				return nil, nil
			}
			sep = fmt.Sprint(a[0])
			a = a[1:]
		}
		var b strings.Builder
		first := true
		for _, v := range a {
			if v != nil {
				if !first {
					b.WriteString(sep)
				}
				first = false
				switch x := v.(type) {
				case string:
					b.WriteString(x)
				case []byte:
					b.Write(x)
				default:
					fmt.Fprint(&b, x)
				}
			}
		}
		return b.String(), nil
	}, nodes...)}, nil
}
func bindExtremum(t *translator, name string, args []term) (term, error) {
	kind := args[0].kind
	for _, v := range args {
		if v.kind == "null" {
			continue
		}
		if kind == "null" {
			kind = v.kind
		}
		if numeric(v.kind) && numeric(kind) {
			if v.kind != kind {
				kind = "number"
			}
			continue
		}
		if v.kind != "text" || kind != "text" {
			return term{}, fmt.Errorf("%s expects text or numbers", name)
		}
	}
	return t.invoke(kind, args, func(a []any) (any, error) {
		best := a[0]
		for _, v := range a[1:] {
			c, ok := numericOrder(v, best)
			if !ok {
				c = strings.Compare(v.(string), best.(string))
			}
			if name == "greatest" && c > 0 || name == "least" && c < 0 {
				best = v
			}
		}
		if kind == "number" {
			return real(best)
		}
		return best, nil
	}), nil
}

func unaryMath(fn func(float64) float64) scalarDef {
	return numericCall(1, 1, func(a []any) float64 { return fn(numberArg(a[0])) })
}

func binaryMath(fn func(float64, float64) float64) scalarDef {
	return numericCall(2, 2, func(a []any) float64 { return fn(numberArg(a[0]), numberArg(a[1])) })
}

func numberArg(v any) float64 {
	if x, ok := v.(float64); ok {
		return x
	}
	return float64(asInteger(v))
}

func logarithm(a []any) float64 {
	x := numberArg(a[0])
	if len(a) == 1 {
		return math.Log10(x)
	}
	if x <= 0 || x == 1 {
		return math.NaN()
	}
	return math.Log(numberArg(a[1])) / math.Log(x)
}

func numericCall(min, max int, fn func([]any) float64) scalarDef {
	eval := func(a []any) (any, error) {
		x := fn(a)
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, nil
		}
		return x, nil
	}
	return bound(min, max, func(t *translator, name string, args []term) (term, error) {
		for _, a := range args {
			if !numeric(a.kind) && a.kind != "null" {
				return term{}, fmt.Errorf("%s expects numbers", name)
			}
		}
		return t.invoke("number", args, eval), nil
	})
}

func signCall(a []any) (any, error) {
	x, err := real(a[0])
	if err != nil {
		return nil, err
	}
	if x < 0 {
		return int64(-1), nil
	}
	if x > 0 {
		return int64(1), nil
	}
	return int64(0), nil
}

func real(v any) (float64, error) {
	switch x := v.(type) {
	case int:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case float64:
		return x, nil
	}
	return 0, fmt.Errorf("expected a number")
}

func stringCall(name string, a []any) (any, error) {
	s, ok := a[0].(string)
	switch name {
	case "hex", "base64", "octet_length":
		data, blob := a[0].([]byte)
		if !blob {
			if !ok {
				s = fmt.Sprint(a[0])
			}
			data = []byte(s)
		}
		switch name {
		case "hex":
			return strings.ToUpper(hex.EncodeToString(data)), nil
		case "base64":
			return base64.StdEncoding.EncodeToString(data), nil
		default:
			return int64(len(data)), nil
		}
	}
	if !ok {
		return nil, fmt.Errorf("%s expects text", name)
	}
	switch name {
	case "unhex":
		v, err := hex.DecodeString(s)
		if err != nil {
			return nil, nil
		}
		return v, nil
	case "unbase64":
		return base64.StdEncoding.DecodeString(s)
	case "reverse":
		var b strings.Builder
		b.Grow(len(s))
		for len(s) > 0 {
			r, n := utf8.DecodeLastRuneInString(s)
			b.WriteRune(r)
			s = s[:len(s)-n]
		}
		return b.String(), nil
	case "instr":
		sub, ok := a[1].(string)
		if !ok {
			return nil, fmt.Errorf("instr expects text")
		}
		i := strings.Index(s, sub)
		if i < 0 {
			return int64(0), nil
		}
		return int64(simd.RuneCount(s[:i]) + 1), nil
	}
	pos := 1
	if name == "split_part" {
		pos = 2
	}
	n, ok := a[pos].(int64)
	if i, isInt := a[pos].(int); isInt {
		n, ok = int64(i), true
	}
	if !ok {
		return nil, fmt.Errorf("%s expects an integer", name)
	}
	const maxExpansion = 16 << 20
	switch name {
	case "split_part":
		sep, ok := a[1].(string)
		if !ok || sep == "" || n == 0 {
			return nil, fmt.Errorf("expected a delimiter and nonzero part")
		}
		if n < 0 {
			n += int64(strings.Count(s, sep)) + 2
		}
		if n <= 0 {
			return "", nil
		}
		for ; n > 1; n-- {
			_, tail, found := strings.Cut(s, sep)
			if !found {
				return "", nil
			}
			s = tail
		}
		head, _, _ := strings.Cut(s, sep)
		return head, nil
	case "repeat":
		if n <= 0 || s == "" {
			return "", nil
		}
		if n > int64(maxExpansion/len(s)) {
			return nil, fmt.Errorf("repeat too large")
		}
		return strings.Repeat(s, int(n)), nil
	}
	size := int64(simd.RuneCount(s))
	if name == "left" || name == "right" {
		if n < 0 {
			n += size
		}
		n = max(0, min(size, n))
		if name == "right" {
			return s[prefixBytes(s, size-n):], nil
		}
	}
	if n <= size {
		return s[:prefixBytes(s, max(0, n))], nil
	}
	pad := " "
	if len(a) == 3 {
		pad, ok = a[2].(string)
		if !ok || pad == "" {
			return nil, fmt.Errorf("expected nonempty padding")
		}
	}
	count := int64(simd.RuneCount(pad))
	times := (n - size) / count
	if times > int64(maxExpansion/len(pad)) {
		return nil, fmt.Errorf("padding too large")
	}
	tail := prefixBytes(pad, (n-size)%count)
	if times*int64(len(pad))+int64(tail) > maxExpansion {
		return nil, fmt.Errorf("padding too large")
	}
	var b strings.Builder
	b.Grow(len(s) + int(times)*len(pad) + tail)
	if name == "rpad" {
		b.WriteString(s)
	}
	for range times {
		b.WriteString(pad)
	}
	b.WriteString(pad[:tail])
	if name == "lpad" {
		b.WriteString(s)
	}
	return b.String(), nil
}

func prefixBytes(s string, n int64) int {
	for i := range s {
		if n == 0 {
			return i
		}
		n--
	}
	return len(s)
}
