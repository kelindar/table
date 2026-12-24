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

// Bind the function and check its arity once. SQL NULL propagates through
// these scalar calls. CASE and COALESCE keep their separate lazy lowering.
func (t *translator) scalar(name string, args []term) (term, error) {
	size := len(args)
	kind := "text"
	var fn func([]any) (any, error)
	switch name {
	case "json_array", "json_object", "json_set", "json_remove", "json_patch":
		return t.document(name, args)
	case "ceil", "ceiling", "floor", "sqrt", "power", "pow", "log", "log10", "ln", "exp":
		if size < 1 || size > 2 || size == 2 && name != "pow" && name != "power" && name != "log" || size == 1 && (name == "pow" || name == "power") {
			return term{}, fmt.Errorf("wrong argument count for %s", name)
		}
		for _, a := range args {
			if !numeric(a.kind) && a.kind != "null" {
				return term{}, fmt.Errorf("%s expects numbers", name)
			}
		}
		kind = "number"
		fn = func(a []any) (any, error) {
			number := func(x any) float64 {
				if v, ok := x.(float64); ok {
					return v
				}
				return float64(asInteger(x))
			}
			x := number(a[0])
			switch name {
			case "ceil", "ceiling":
				x = math.Ceil(x)
			case "floor":
				x = math.Floor(x)
			case "sqrt":
				x = math.Sqrt(x)
			case "power", "pow":
				x = math.Pow(x, number(a[1]))
			case "ln":
				x = math.Log(x)
			case "exp":
				x = math.Exp(x)
			default:
				if len(a) == 2 {
					if x <= 0 || x == 1 {
						return nil, nil
					}
					x = math.Log(number(a[1])) / math.Log(x)
				} else {
					x = math.Log10(x)
				}
			}
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return nil, nil
			}
			return x, nil
		}
	case "abs":
		if size != 1 || (!numeric(args[0].kind) && args[0].kind != "null") {
			return term{}, fmt.Errorf("abs expects a number")
		}
		kind = args[0].kind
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
	case "substr", "substring", "trim", "ltrim", "rtrim", "replace":
		if size < 1 || size > 3 || (name == "substr" || name == "substring") && size < 2 || strings.HasSuffix(name, "trim") && size > 2 || name == "replace" && size != 3 {
			return term{}, fmt.Errorf("wrong argument count for %s", name)
		}
		for i, a := range args {
			want := "text"
			if i > 0 && (name == "substr" || name == "substring") {
				want = "integer"
			}
			if a.kind != want && a.kind != "null" && a.kind != "scalar" {
				return term{}, fmt.Errorf("%s expects %s at argument %d", name, want, i+1)
			}
		}
		fn = func(a []any) (any, error) { return textCall(name, a) }
	case "json_extract", "json_type", "json_array_length", "json_valid", "->", "->>":
		if size < 1 || size > 2 || name == "json_valid" && size != 1 || (name == "json_extract" || name == "->" || name == "->>") && size != 2 {
			return term{}, fmt.Errorf("wrong argument count for %s", name)
		}
		switch name {
		case "json_valid":
			kind = "boolean"
		case "json_array_length":
			kind = "integer"
		case "json_extract", "->>":
			kind = "scalar"
		case "->":
			kind = "json"
		}
		fn = func(a []any) (any, error) { return jsonCall(name, a) }
	case "date", "time", "datetime", "unixepoch", "strftime", "julianday":
		if size < 1 || name == "strftime" && size < 2 {
			return term{}, fmt.Errorf("missing arguments for %s", name)
		}
		switch name {
		case "datetime":
			kind = "date"
		case "unixepoch":
			kind = "integer"
		case "julianday":
			kind = "number"
		}
		fn = func(a []any) (any, error) { return dateCall(name, a) }
	default:
		return term{}, fmt.Errorf("unsupported function %q%s", name, Suggest(name, strings.Fields(Functions)))
	}
	return t.invoke(kind, args, fn), nil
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
	return t.invoke(kind, []term{v}, func(a []any) (any, error) {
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
			return strconv.ParseFloat(strings.TrimSpace(s), 64)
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
	v := gjson.Parse(raw)
	if len(a) > 1 {
		path := fmt.Sprint(a[1])
		if name == "->" || name == "->>" {
			if !strings.HasPrefix(path, "$") {
				path = "$." + path
			}
		}
		if !strings.HasPrefix(path, "$") {
			return nil, fmt.Errorf("invalid JSON path %q", path)
		}
		for path = path[1:]; len(path) > 0; {
			var key string
			switch path[0] {
			case '.':
				path = path[1:]
				end := strings.IndexAny(path, ".[")
				if end < 0 {
					end = len(path)
				}
				key, path = path[:end], path[end:]
				if key == "" || strings.ContainsAny(key, "*?#@|!\\") {
					return nil, fmt.Errorf("invalid JSON field")
				}
			case '[':
				var ok bool
				key, path, ok = strings.Cut(path[1:], "]")
				if _, err := strconv.ParseUint(key, 10, 32); !ok || err != nil {
					return nil, fmt.Errorf("invalid JSON array index")
				}
				if !v.IsArray() {
					return nil, nil
				}
			default:
				return nil, fmt.Errorf("invalid JSON path")
			}
			v = v.Get(key)
		}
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

// VectorFunction identifies calls bound by the row reader.
func VectorFunction(name string) bool {
	switch strings.ToLower(name) {
	case "cosine_distance", "cosine_similarity", "vector_dimensions", "vector_norm", "vector_normalize", "l2_distance", "dot_product":
		return true
	}
	return false
}

// Functions lists scalar calls available through SQL introspection.
const Functions = "abs ceil ceiling coalesce cosine_distance cosine_similarity vector_norm vector_dimensions vector_normalize dot_product l2_distance date datetime exp floor ifnull json_array json_array_length json_extract json_object json_patch json_remove json_set json_type json_valid julianday length ln log log10 lower ltrim nullif pow power replace round rtrim sqrt strftime substr substring time trim unixepoch upper"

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
