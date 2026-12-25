package expr

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kelindar/table/internal/simd"
	sql "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

const (
	kindNull    = "null"
	kindBoolean = "boolean"
	kindText    = "text"
	kindNumber  = "number"
	kindInteger = "integer"
)

func bindAbs(_ *translator, _ string, args []term) (term, error) {
	kind := args[0].kind
	if !numeric(kind) && kind != kindNull {
		return term{}, fmt.Errorf("abs expects a number")
	}
	read, constant := args[0].operand()
	return term{kind: kind, eval: func(f *frame) (scalar, error) {
		v := constant
		var err error
		if read != nil {
			v, err = read(f)
		}
		switch {
		case err != nil || !v.valid:
			return v, err
		case kind == kindNumber:
			v.f = math.Abs(v.f)
		default:
			v.i, err = absInteger(v.i)
			v.valid = err == nil
		}
		return v, err
	}}, nil
}

func absInteger(n int64) (int64, error) {
	switch {
	case n == math.MinInt64:
		return 0, fmt.Errorf("integer overflow in abs")
	case n < 0:
		return -n, nil
	default:
		return n, nil
	}
}

func bindRound(t *translator, _ string, args []term) (term, error) {
	if (!numeric(args[0].kind) && args[0].kind != kindNull) || len(args) == 2 && args[1].kind != kindInteger && args[1].kind != kindNull {
		return term{}, fmt.Errorf("round expects a number and optional integer precision")
	}
	return t.invoke(kindNumber, args, func(a []any) (any, error) {
		v := numberArg(a[0])
		digits := 0
		if len(a) == 2 {
			n, ok := a[1].(int64)
			if !ok {
				return nil, fmt.Errorf("expected integer precision")
			}
			digits = int(max(-308, min(308, n)))
		}
		scale := math.Pow10(digits)
		if math.IsInf(v*scale, 0) {
			return v, nil
		}
		return math.Round(v*scale) / scale, nil
	}), nil
}

func bindText(t *translator, name string, args []term) (term, error) {
	for i, a := range args {
		want := "text"
		if i > 0 && (name == "substr" || name == "substring") {
			want = "integer"
		}
		if !a.accepts(want) && a.kind != kindScalar {
			return term{}, fmt.Errorf("%s expects %s at argument %d", name, want, i+1)
		}
	}
	return t.invoke(kindText, args, named(name, textCall)), nil
}

func (t *translator) invoke(kind string, args []term, fn evaluatorFunc) term {
	return t.call(kind, args, true, fn)
}

// SQL functions evaluate arguments in order, including arguments after
// a NULL. Only strict functions skip the call itself when any input is NULL.
func (t *translator) call(kind string, args []term, strict bool, fn evaluatorFunc) term {
	start := t.slots
	t.slots += len(args)
	return term{kind: kind, run: func(f *frame) (any, error) {
		values := f.slots[start : start+len(args) : start+len(args)]
		missing := false
		for i, arg := range args {
			v, err := arg.read(f)
			if err != nil {
				return nil, err
			}
			values[i] = v
			missing = missing || v == nil
		}
		if strict && missing {
			return nil, nil
		}
		return fn(values)
	}}
}

func substring(s string, start, length int64, bounded bool) string {
	size := int64(len(s))
	ascii := start < 0 && simd.IsASCII(s)
	if start < 0 {
		if !ascii {
			size = int64(simd.RuneCount(s))
		}
		start += size
	} else {
		start--
	}
	end := size
	if bounded {
		if length < 0 {
			end = start
			start = max(0, start) + length
		} else {
			end = min(start, size) + min(length, math.MaxInt64-size)
		}
	}
	start = max(0, min(start, size))
	end = max(start, min(end, size))
	// A byte length is an upper bound on the rune count. Convert
	// offsets only within the requested prefix and copy just the result.
	if ascii || simd.IsASCII(s[:end]) {
		return strings.Clone(s[start:end])
	}
	tail := s[PrefixBytes(s, start):]
	part := tail[:PrefixBytes(tail, end-start)]
	if !utf8.ValidString(part) {
		return string([]rune(part))
	}
	return strings.Clone(part)
}

func textCall(name string, a []any) (any, error) {
	s, ok := a[0].(string)
	if !ok {
		return nil, fmt.Errorf("%s expects text", name)
	}
	if name == "substr" || name == "substring" {
		start, ok := a[1].(int64)
		var length int64
		if ok && len(a) == 3 {
			length, ok = a[2].(int64)
		}
		if !ok {
			return nil, fmt.Errorf("substr expects integer offsets")
		}
		return substring(s, start, length, len(a) == 3), nil
	}
	cut := " "
	if len(a) > 1 {
		cut, ok = a[1].(string)
		if !ok {
			return nil, fmt.Errorf("%s expects text", name)
		}
	}
	switch name {
	case "replace":
		replacement, ok := a[2].(string)
		if !ok {
			return nil, fmt.Errorf("replace expects text")
		}
		if cut == "" {
			return s, nil
		}
		return strings.ReplaceAll(s, cut, replacement), nil
	case "ltrim":
		return strings.TrimLeft(s, cut), nil
	case "rtrim":
		return strings.TrimRight(s, cut), nil
	default:
		return strings.Trim(s, cut), nil
	}
}

func (t *translator) convert(c *sql.CastExpr, try bool) (term, error) {
	v, err := t.translate(c.X)
	if err != nil {
		return term{}, err
	}
	var kind string
	switch strings.ToUpper(c.Type.Name.Name) {
	case "TEXT", "STRING":
		kind = "text"
	case "INTEGER", "INT":
		kind = "integer"
	case "REAL", "FLOAT", "DOUBLE":
		kind = "number"
	case "BOOLEAN", "BOOL":
		kind = "boolean"
	case "DATETIME":
		kind = "date"
	case "BLOB":
		kind = "blob"
	case "JSON":
		kind = "json"
	default:
		return term{}, fmt.Errorf("unsupported cast to %s", c.Type.Name.Name)
	}
	if v.eval != nil && numeric(v.kind) && numeric(kind) {
		if kind == v.kind {
			return v, nil
		}
		return term{kind: kind, eval: func(f *frame) (scalar, error) {
			n, err := v.eval(f)
			if err != nil || !n.valid {
				return scalar{}, err
			}
			if kind == "number" {
				return scalar{f: float64(n.i), valid: true}, nil
			}
			if math.IsNaN(n.f) || n.f < math.MinInt64 || n.f >= 1<<63 {
				if try {
					return scalar{}, nil
				}
				return scalar{}, fmt.Errorf("integer overflow")
			}
			return scalar{i: int64(n.f), valid: true}, nil
		}}, nil
	}
	return t.invoke(kind, []term{v}, func(a []any) (result any, err error) {
		if try {
			defer func() {
				if err != nil {
					result, err = nil, nil
				}
			}()
		}
		x := a[0]
		if kind == "date" {
			return dateValue(x)
		}
		if kind == "integer" {
			switch n := x.(type) {
			case bool:
				if n {
					return int64(1), nil
				}
				return int64(0), nil
			case float64:
				if n < math.MinInt64 || n >= 1<<63 {
					return nil, fmt.Errorf("integer overflow")
				}
				return int64(n), nil
			}
		}
		var s string
		switch n := x.(type) {
		case []byte:
			s = string(n)
		case time.Time:
			s = n.UTC().Format(time.RFC3339Nano)
		default:
			s = fmt.Sprint(n)
		}
		switch kind {
		case "integer":
			return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		case "number":
			n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
			if err == nil && (math.IsInf(n, 0) || math.IsNaN(n)) {
				err = fmt.Errorf("non-finite result")
			}
			return n, err
		case "boolean":
			return strconv.ParseBool(s)
		case "json":
			if !json.Valid([]byte(s)) {
				return nil, fmt.Errorf("invalid JSON")
			}
			return []byte(s), nil
		case "blob":
			return []byte(s), nil
		default:
			return s, nil
		}
	}), nil
}

func jsonCall(name string, a []any) (any, error) {
	var raw string
	switch v := a[0].(type) {
	case []byte:
		raw = string(v)
	case string:
		raw = v
	default:
		return nil, fmt.Errorf("%s expects JSON or text", name)
	}
	if name == "json_valid" {
		return gjson.Valid(raw), nil
	}
	if !gjson.Valid(raw) {
		return nil, fmt.Errorf("invalid JSON")
	}
	var path any
	if len(a) > 1 {
		path = a[1]
	}
	return jsonPathValue(name, gjson.Parse(raw), path)
}

// A literal path on a stored JSON field needs no argument slice or
// repeated validation. The row reader owns the cached document.
func (t *translator) extract(name, kind string, args []term) term {
	if read := args[0].document; read != nil && len(args) == 2 {
		if path, ok := args[1].literal(); ok && path != nil {
			return term{kind: kind, run: func(*frame) (any, error) {
				v, ok := read()
				if !ok {
					return nil, nil
				}
				return jsonPathValue(name, v, path)
			}}
		}
	}
	return t.invoke(kind, args, named(name, jsonCall))
}

func jsonPathValue(name string, v gjson.Result, input any) (any, error) {
	if input != nil {
		var err error
		v, err = lookupPath(v, name, input)
		if err != nil {
			return nil, err
		}
	}
	if name == "json_exists" {
		return v.Exists(), nil
	}
	if !v.Exists() {
		return nil, nil
	}
	if name == "->" {
		return []byte(v.Raw), nil
	}
	if name == "json_array_length" {
		if !v.IsArray() {
			return int64(0), nil
		}
		var count int64
		v.ForEach(func(_, _ gjson.Result) bool { count++; return true })
		return count, nil
	}
	return jsonScalar(name, v)
}

func lookupPath(v gjson.Result, name string, input any) (gjson.Result, error) {
	path, ok := input.(string)
	if !ok {
		path = fmt.Sprint(input)
	}
	if (name == "->" || name == "->>") && !strings.HasPrefix(path, "$") {
		path = "$." + path
	}
	if !strings.HasPrefix(path, "$") {
		return gjson.Result{}, fmt.Errorf("invalid JSON path %q", path)
	}
	for path = path[1:]; len(path) > 0; {
		index := path[0] == '['
		key, rest, err := pathStep(path)
		if err != nil {
			return gjson.Result{}, err
		}
		if index && !v.IsArray() {
			return gjson.Result{}, nil
		}
		v = v.Get(key)
		path = rest
	}
	return v, nil
}

func pathStep(path string) (string, string, error) {
	switch path[0] {
	case '.':
		path = path[1:]
		end := strings.IndexAny(path, ".[")
		if end < 0 {
			end = len(path)
		}
		key := path[:end]
		if key == "" || strings.ContainsAny(key, "*?#@|!\\") {
			return "", "", fmt.Errorf("invalid JSON field")
		}
		return key, path[end:], nil
	case '[':
		key, rest, ok := strings.Cut(path[1:], "]")
		if _, err := strconv.ParseUint(key, 10, 32); !ok || err != nil {
			return "", "", fmt.Errorf("invalid JSON array index")
		}
		return key, rest, nil
	}
	return "", "", fmt.Errorf("invalid JSON path")
}

func jsonScalar(name string, v gjson.Result) (any, error) {
	kind := v.Type.String()
	switch v.Type {
	case gjson.JSON:
		kind = "object"
		if v.IsArray() {
			kind = "array"
		}
	case gjson.String:
		kind = "text"
	case gjson.Number:
		kind = "integer"
		if strings.ContainsAny(v.Raw, ".eE") {
			kind = "real"
		}
	default:
		kind = strings.ToLower(kind)
	}
	if name == "json_type" {
		return kind, nil
	}
	switch kind {
	case "integer":
		return strconv.ParseInt(v.Raw, 10, 64)
	case "array", "object":
		return v.Raw, nil
	default:
		return v.Value(), nil
	}
}

// Suggest handles common single-character edits and adjacent transpositions.
func Suggest(name string, candidates []string) string {
	if len(name) > 128 {
		return ""
	}
	x := strings.ToLower(name)
	for _, v := range candidates {
		a, b := x, strings.ToLower(v)
		if len(a) > len(b) {
			a, b = b, a
		}
		if len(b)-len(a) > 1 {
			continue
		}
		for len(a) > 0 && a[0] == b[0] {
			a, b = a[1:], b[1:]
		}
		if a == b || len(a) < len(b) && a == b[1:] || len(a) == len(b) && len(a) > 0 && a[1:] == b[1:] || len(a) > 1 && a[0] == b[1] && a[1] == b[0] && a[2:] == b[2:] {
			return fmt.Sprintf(". Did you mean %q?", v)
		}
	}
	return ""
}
