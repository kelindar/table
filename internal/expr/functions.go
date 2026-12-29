package expr

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/kelindar/table/internal/simd"
)

func bindConcat(t *translator, name string, args []term) (term, error) {
	return t.call("text", args, false, func(a []any) (any, error) {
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
	}), nil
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
			c, _ := valueOrder(v, best, false)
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
	return numericCall(1, 1, fn, nil)
}

func binaryMath(fn func(float64, float64) float64) scalarDef {
	return numericCall(2, 2, nil, fn)
}

func numberArg(v any) float64 {
	if x, ok := v.(float64); ok {
		return x
	}
	n, ok := v.(int64)
	if !ok {
		panic("expected number")
	}
	return float64(n)
}

func logarithm(base, x float64) float64 {
	if base <= 0 || base == 1 {
		return math.NaN()
	}
	return math.Log(x) / math.Log(base)
}

func round(x, digits float64) float64 {
	scale := math.Pow10(int(max(-308, min(308, digits))))
	if math.IsInf(x*scale, 0) {
		return x
	}
	return math.Round(x*scale) / scale
}

func numericCall(lo, hi int, unary func(float64) float64, binary func(float64, float64) float64) scalarDef {
	return bound(lo, hi, func(_ *translator, name string, args []term) (term, error) {
		rounding := name == "round"
		if rounding && (!args[0].arithmetic() || len(args) == 2 && !args[1].accepts(kindInteger)) {
			return term{}, fmt.Errorf("round expects a number and optional integer precision")
		}
		for i := range args {
			if !args[i].arithmetic() {
				return term{}, fmt.Errorf("%s expects numbers", name)
			}
		}
		return term{kind: kindNumber, eval: mathEvaluator(args, unary, binary, rounding)}, nil
	})
}

func mathEvaluator(args []term, unary func(float64) float64, binary func(float64, float64) float64, rounding bool) evaluator {
	return func(f *frame) (scalar, error) {
		// Like other strict calls, evaluate every argument even after a NULL.
		var a [2]float64
		valid := true
		for i := range args {
			v, err := args[i].readScalar(f)
			if err != nil {
				return scalar{}, err
			}
			valid = valid && v.valid
			a[i] = v.f
			if args[i].kind == kindInteger {
				a[i] = float64(v.i)
			}
		}
		if !valid {
			return scalar{}, nil
		}
		var x float64
		if len(args) == 1 {
			x = unary(a[0])
		} else {
			x = binary(a[0], a[1])
		}
		return scalar{f: x, valid: rounding || math.Abs(x) <= math.MaxFloat64}, nil
	}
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
			return s[PrefixBytes(s, size-n):], nil
		}
	}
	if n <= size {
		return s[:PrefixBytes(s, max(0, n))], nil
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
	tail := PrefixBytes(pad, (n-size)%count)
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

// PrefixBytes returns the byte length of the first n runes, capped at len(s).
func PrefixBytes(s string, n int64) int {
	if n >= int64(len(s)) {
		return len(s)
	}
	if simd.IsASCII(s[:n]) {
		return int(n)
	}
	for i := range s {
		if n == 0 {
			return i
		}
		n--
	}
	return len(s)
}
