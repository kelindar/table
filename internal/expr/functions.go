package expr

import (
	"cmp"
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
		if v.kind == kindNull {
			continue
		}
		if kind == kindNull {
			kind = v.kind
		}
		if !Compatible(kind, v.kind) || kind != kindText && !numeric(kind) {
			return term{}, fmt.Errorf("%s expects text or numbers", name)
		}
		if kind != v.kind {
			kind = kindNumber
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
		if kind == kindNumber {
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
	if math.IsNaN(x) {
		return int64(0), nil
	}
	return int64(cmp.Compare(x, 0)), nil
}

var errNumber = fmt.Errorf("expected a number")

func real(v any) (float64, error) {
	switch x := v.(type) {
	case int64:
		return float64(x), nil
	case float64:
		return x, nil
	}
	return 0, errNumber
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
			const digits = "0123456789ABCDEF"
			var b strings.Builder
			b.Grow(2 * len(data))
			for _, c := range data {
				b.WriteByte(digits[c>>4])
				b.WriteByte(digits[c&15])
			}
			return b.String(), nil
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
	case "left":
		if n < 0 {
			n += int64(simd.RuneCount(s))
		}
		return s[:PrefixBytes(s, max(0, n))], nil
	case "right":
		if n >= 0 {
			n = int64(simd.RuneCount(s)) - n
		} else {
			// Clamp before negating so MinInt64 cannot overflow.
			n = -max(n, -int64(len(s)))
		}
		return s[PrefixBytes(s, max(0, n)):], nil
	}
	size := int64(simd.RuneCount(s))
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
	tail := PrefixBytes(pad, (n-size)%count)
	if tail > maxExpansion || times > int64((maxExpansion-tail)/len(pad)) {
		return nil, fmt.Errorf("padding too large")
	}
	width := int(times)*len(pad) + tail
	var b strings.Builder
	b.Grow(len(s) + width)
	if name == "rpad" {
		b.WriteString(s)
	}
	start := b.Len()
	end := start + width
	// Double the completed padding on each iteration.
	for b.Len() < end {
		b.WriteString(pad[:min(len(pad), end-b.Len())])
		pad = b.String()[start:]
	}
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
