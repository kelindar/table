package expr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const jsonRemove = "json_remove"

func (t *translator) document(name string, args []term) (term, error) {
	n := len(args)
	switch name {
	case "json_object":
		if n%2 != 0 {
			return term{}, fmt.Errorf("json_object requires key/value pairs")
		}
	case "json_set", "json_insert", "json_replace":
		if n%2 == 0 {
			return term{}, fmt.Errorf("json_set requires a document and path/value pairs")
		}
	}
	return t.call("json", args, false, func(a []any) (any, error) {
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
			remove := name == jsonRemove
			if !remove {
				i++
			}
			if path == "$" && remove {
				return nil, nil
			}
			doc, err = editJSON(doc, name, path, a[i])
			if err != nil {
				return nil, err
			}
		}
		return doc, nil
	}), nil
}

func editJSON(doc []byte, name, path string, value any) ([]byte, error) {
	if path == "$" {
		if name == "json_insert" {
			return doc, nil
		}
		return json.Marshal(value)
	}
	key, err := mutationPath(path, doc, name == jsonRemove)
	switch {
	case err != nil || key == "":
		return doc, err
	case name == jsonRemove:
		return sjson.DeleteBytes(doc, key)
	case name == "json_insert" || name == "json_replace":
		if gjson.GetBytes(doc, key).Exists() == (name == "json_insert") {
			return doc, nil
		}
	}
	return sjson.SetBytes(doc, key, value)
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
	v := gjson.Parse(codec.Borrow(doc))
	var b strings.Builder
	skip := false
	for path = path[1:]; len(path) > 0; {
		if b.Len() != 0 {
			b.WriteByte('.')
		}
		part, rest, err := pathStep(path, true)
		if err != nil {
			return "", err
		}
		switch path[0] {
		case '.':
			if strings.ContainsAny(part, ":]{") || part[0] == '-' || part[0] >= '0' && part[0] <= '9' {
				return "", fmt.Errorf("invalid JSON field")
			}
			skip = skip || v.Exists() && !v.IsObject()
		case '[':
			skip = skip || v.Exists() && !v.IsArray()
			size := v.Get("#").Int()
			if part == "#" {
				part = strconv.FormatInt(size, 10)
			}
			index, err := strconv.ParseUint(part, 10, 32)
			if err != nil {
				return "", fmt.Errorf("invalid JSON array index")
			}
			skip = skip || index > uint64(size) || remove && index == uint64(size)
		}
		if !skip && b.Len() == 0 && rest == "" {
			return part, nil
		}
		b.WriteString(part)
		path = rest
		if path != "" {
			v = v.Get(part)
		}
	}
	if skip {
		return "", nil
	}
	return b.String(), nil
}

func jsonQuery(name string, a []any) (any, error) {
	// Neither operation retains the parsed inputs after returning.
	var docs [2]gjson.Result
	for i, arg := range a {
		data, err := documentBytes(arg)
		if err != nil {
			return nil, err
		}
		docs[i] = gjson.Parse(codec.Borrow(data))
	}
	if name == "json_contains" {
		return containsJSON(docs[0], docs[1]), nil
	}
	if !docs[0].IsObject() {
		return nil, nil
	}
	keys := []string{}
	docs[0].ForEach(func(k, _ gjson.Result) bool { keys = append(keys, k.Str); return true })
	return json.Marshal(keys)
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
