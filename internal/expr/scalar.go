package expr

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/expr-lang/expr/ast"
	"github.com/kelindar/table/internal/simd"
	sql "github.com/rqlite/sql"
	"github.com/tidwall/gjson"
)

func bindMath(t *translator, name string, args []term) (term, error) {
	size := len(args)
	kind := "number"
	var fn evaluatorFunc
	switch name {
	case "abs":
		if size != 1 || (!numeric(args[0].kind) && args[0].kind != "null") {
			return term{}, fmt.Errorf("abs expects a number")
		}
		kind = args[0].kind
		if read := args[0].eval; read != nil {
			return term{kind: kind, eval: func(env any) (scalar, error) {
				v, err := read(env)
				if err != nil || !v.valid {
					return v, err
				}
				switch {
				case kind == "number":
					v.f = math.Abs(v.f)
				case v.i == math.MinInt64:
					return scalar{}, fmt.Errorf("integer overflow in abs")
				case v.i < 0:
					v.i = -v.i
				}
				return v, nil
			}}, nil
		}
		fn = func(a []any) (any, error) {
			if f, ok := a[0].(float64); ok {
				return math.Abs(f), nil
			}
			n := asInteger(a[0])
			if n == math.MinInt64 {
				return nil, fmt.Errorf("integer overflow in abs")
			}
			if n < 0 {
				n = -n
			}
			return n, nil
		}
	case "round":
		if size < 1 || size > 2 || (!numeric(args[0].kind) && args[0].kind != "null") || size == 2 && args[1].kind != "integer" && args[1].kind != "null" {
			return term{}, fmt.Errorf("round expects a number and optional integer precision")
		}
		kind = "number"
		fn = func(a []any) (any, error) {
			v, ok := a[0].(float64)
			if !ok {
				v = float64(asInteger(a[0]))
			}
			digits := 0
			if len(a) == 2 {
				digits = int(max(-308, min(308, asInteger(a[1]))))
			}
			scale := math.Pow10(digits)
			if math.IsInf(v*scale, 0) {
				return v, nil
			}
			return math.Round(v*scale) / scale, nil
		}
	}
	return t.invoke(kind, args, fn), nil
}
func bindText(t *translator, name string, args []term) (term, error) {
	for i, a := range args {
		want := "text"
		if i > 0 && (name == "substr" || name == "substring") {
			want = "integer"
		}
		if a.kind != want && a.kind != "null" && a.kind != "scalar" {
			return term{}, fmt.Errorf("%s expects %s at argument %d", name, want, i+1)
		}
	}
	return t.invoke("text", args, named(name, textCall)), nil
}

func (t *translator) invoke(kind string, args []term, fn func([]any) (any, error)) term {
	nodes := make([]ast.Node, len(args))
	for i, v := range args {
		nodes[i] = t.node(v)
	}
	return term{kind: kind, node: t.call(func(a ...any) (any, error) {
		for _, v := range a {
			if v == nil {
				return nil, nil
			}
		}
		return fn(a)
	}, nodes...)}
}

func asInteger(v any) int64 {
	if n, ok := v.(int); ok {
		return int64(n)
	}
	return v.(int64)
}

func textCall(name string, a []any) (any, error) {
	s, ok := a[0].(string)
	if !ok {
		return nil, fmt.Errorf("%s expects text", name)
	}
	if name == "substr" || name == "substring" {
		for _, index := range a[1:] {
			switch index.(type) {
			case int, int64:
			default:
				return nil, fmt.Errorf("substr expects integer offsets")
			}
		}
		start := asInteger(a[1])
		size := int64(len(s))
		// For a bounded positive range only the prefix through its end
		// must be ASCII. Non-ASCII bytes beyond it cannot affect the slice.
		prefix := s
		if len(a) == 3 && start > 0 && start <= size {
			if n := asInteger(a[2]); n >= 0 && n <= size-(start-1) {
				prefix = s[:start-1+n]
			}
		}
		var runes []rune
		ascii := simd.IsASCII(prefix)
		if !ascii {
			runes = []rune(s)
			size = int64(len(runes))
		}
		if start < 0 {
			start += size
		} else {
			start--
		}
		end := size
		if len(a) == 3 {
			length := asInteger(a[2])
			if length < 0 {
				end = start
				start = max(0, start) + length
			} else {
				end = min(start, size) + min(length, math.MaxInt64-size)
			}
		}
		start = max(0, min(start, size))
		end = max(start, min(end, size))
		if ascii {
			return strings.Clone(s[start:end]), nil
		}
		return string(runes[start:end]), nil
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

func (t *translator) cast(c *sql.CastExpr) (term, error) {
	return t.convert(c, false)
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
		return term{kind: kind, eval: func(env any) (scalar, error) {
			n, err := v.eval(env)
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

// A literal path on a stored JSON field needs no VM argument slice or
// repeated validation. The row reader owns the cached document.
func (t *translator) extract(name, kind string, args []term) term {
	if read := args[0].document; read != nil && len(args) == 2 {
		if path, ok := args[1].node.(*ast.ConstantNode); ok && path.Value != nil {
			return term{kind: kind, node: t.call(func(...any) (any, error) {
				v, ok := read()
				if !ok {
					return nil, nil
				}
				return jsonPathValue(name, v, path.Value)
			})}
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
