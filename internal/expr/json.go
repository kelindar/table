package expr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/expr-lang/expr/ast"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (t *translator) document(name string, args []term) (term, error) {
	n := len(args)
	switch name {
	case "json_object":
		if n%2 != 0 {
			return term{}, fmt.Errorf("json_object requires key/value pairs")
		}
	case "json_set", "json_insert", "json_replace":
		if n < 3 || n%2 == 0 {
			return term{}, fmt.Errorf("json_set requires a document and path/value pairs")
		}
	case "json_patch":
		if n != 2 {
			return term{}, fmt.Errorf("json_patch requires two documents")
		}
	case "json_remove":
		if n < 2 {
			return term{}, fmt.Errorf("json_remove requires a document and paths")
		}
	}
	nodes := make([]ast.Node, n)
	for i, arg := range args {
		nodes[i] = t.node(arg)
	}
	return term{kind: "json", node: t.call(func(a ...any) (any, error) {
		for i, v := range a {
			if data, ok := v.([]byte); ok && args[i].kind == "json" {
				a[i] = json.RawMessage(data)
			}
		}
		switch name {
		case "json_array":
			if len(a) == 0 {
				return []byte("[]"), nil
			}
			return json.Marshal(a)
		case "json_object":
			obj := make(map[string]any, n/2)
			for i := 0; i < n; i += 2 {
				key, ok := a[i].(string)
				if !ok {
					return nil, fmt.Errorf("json_object keys must be text")
				}
				obj[key] = a[i+1]
			}
			return json.Marshal(obj)
		}
		if a[0] == nil {
			return nil, nil
		}
		doc, err := documentBytes(a[0])
		if err != nil {
			return nil, err
		}
		if name == "json_patch" {
			if a[1] == nil {
				return nil, nil
			}
			patch, err := documentBytes(a[1])
			if err != nil {
				return nil, err
			}
			var target, changes any
			for _, item := range []struct {
				data []byte
				out  *any
			}{{doc, &target}, {patch, &changes}} {
				dec := json.NewDecoder(bytes.NewReader(item.data))
				dec.UseNumber()
				if err := dec.Decode(item.out); err != nil {
					return nil, err
				}
			}
			return json.Marshal(mergePatch(target, changes))
		}
		for i := 1; i < n; i++ {
			if a[i] == nil {
				return nil, nil
			}
			path, ok := a[i].(string)
			if !ok {
				return nil, fmt.Errorf("JSON paths must be text")
			}
			if path == "$" {
				if name == "json_remove" {
					return nil, nil
				}
				i++
				if name != "json_insert" {
					doc, err = json.Marshal(a[i])
				}
			} else {
				key, errPath := mutationPath(path, doc, name == "json_remove")
				if errPath != nil {
					return nil, errPath
				}
				if name == "json_remove" {
					if key != "" {
						doc, err = sjson.DeleteBytes(doc, key)
					}
				} else {
					i++
					if name == "json_insert" || name == "json_replace" {
						exists := gjson.GetBytes(doc, key).Exists()
						if exists == (name == "json_insert") {
							continue
						}
					}
					if key != "" {
						doc, err = sjson.SetBytes(doc, key, a[i])
					}
				}
			}
			if err != nil {
				return nil, err
			}
		}
		return doc, nil
	}, nodes...)}, nil
}

func documentBytes(v any) ([]byte, error) {
	var data []byte
	switch x := v.(type) {
	case json.RawMessage:
		data = x
	case []byte:
		data = x
	case string:
		data = []byte(x)
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("invalid JSON document")
	}
	return data, nil
}

// Merge patch replaces scalars and arrays, and removes object keys set to null.
func mergePatch(target, changes any) any {
	patch, ok := changes.(map[string]any)
	if !ok {
		return changes
	}
	obj, ok := target.(map[string]any)
	if !ok {
		obj = make(map[string]any, len(patch))
	}
	for key, v := range patch {
		if v == nil {
			delete(obj, key)
		} else {
			obj[key] = mergePatch(obj[key], v)
		}
	}
	return obj
}

// Translate simple SQL paths only. Validate array offsets before calling
// sjson so a large index cannot allocate an arbitrarily padded array.
func mutationPath(path string, doc []byte, remove bool) (string, error) {
	if !strings.HasPrefix(path, "$") {
		return "", fmt.Errorf("invalid JSON path %q", path)
	}
	v := gjson.ParseBytes(doc)
	var b strings.Builder
	skip := false
	for path = path[1:]; len(path) > 0; {
		if b.Len() != 0 {
			b.WriteByte('.')
		}
		var part string
		switch path[0] {
		case '.':
			path = path[1:]
			end := strings.IndexAny(path, ".[")
			if end < 0 {
				end = len(path)
			}
			part, path = path[:end], path[end:]
			if part == "" || strings.ContainsAny(part, "*?#@|!\\:]{") || part[0] == '-' || part[0] >= '0' && part[0] <= '9' {
				return "", fmt.Errorf("invalid JSON field")
			}
			if v.Exists() && !v.IsObject() {
				skip = true
			}
		case '[':
			var ok bool
			part, path, ok = strings.Cut(path[1:], "]")
			if !ok {
				return "", fmt.Errorf("invalid JSON path")
			}
			if v.Exists() && !v.IsArray() {
				skip = true
			}
			size := v.Get("#").Int()
			if part == "#" {
				part = strconv.FormatInt(size, 10)
			}
			index, err := strconv.ParseUint(part, 10, 32)
			if err != nil {
				return "", fmt.Errorf("invalid JSON array index")
			}
			if index > uint64(size) || remove && index == uint64(size) {
				skip = true
			}
		default:
			return "", fmt.Errorf("invalid JSON path")
		}
		b.WriteString(part)
		v = v.Get(part)
	}
	if skip {
		return "", nil
	}
	return b.String(), nil
}

func jsonQuery(name string, a []any) (any, error) {
	if name == "json_exists" {
		return jsonCall(name, a)
	}
	data, err := documentBytes(a[0])
	if err != nil {
		return nil, err
	}
	v := gjson.ParseBytes(data)
	if name == "json_keys" {
		if !v.IsObject() {
			return nil, nil
		}
		keys := []string{}
		v.ForEach(func(k, _ gjson.Result) bool { keys = append(keys, k.Str); return true })
		return json.Marshal(keys)
	}
	target, err := documentBytes(a[1])
	if err != nil {
		return nil, err
	}
	return containsJSON(v, gjson.ParseBytes(target)), nil
}

// Object containment is recursive. An array contains a value if one
// element contains it, or a candidate array if it contains each item.
func containsJSON(v, w gjson.Result) bool {
	if v.IsArray() {
		if w.IsArray() {
			all := true
			w.ForEach(func(_, x gjson.Result) bool { all = containsJSON(v, x); return all })
			return all
		}
		found := false
		v.ForEach(func(_, x gjson.Result) bool { found = containsJSON(x, w); return !found })
		return found
	}
	if v.IsObject() && w.IsObject() {
		all := true
		w.ForEach(func(k, x gjson.Result) bool {
			child := v.Get(gjson.Escape(k.Str))
			all = child.Exists() && containsJSON(child, x)
			return all
		})
		return all
	}
	return v.Type == w.Type && v.String() == w.String()
}
