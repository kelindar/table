package table

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Schema maps field IDs to TEXT, REAL, INTEGER, BOOLEAN, DATETIME, BLOB,
// JSON, ENUM('a','b'), VECTOR8(n), VECTOR16(n) or VECTOR32(n).
// Type names ignore case. Enum labels are case-sensitive and ordered.
// Double a single quote inside a label to escape it.
type Schema map[string]string

type definition struct {
	kind   Type
	labels []string
	ids    map[string]int
	dims   int
	size   int  // Packed byte width. Variable-length binary fields use zero.
	legacy bool // Persisted VECTOR(n) schema with the original hash.
}

type fields map[string]definition

func (s Schema) compile() (Schema, fields, error) {
	if len(s) == 0 {
		return nil, nil, ErrInvalidSchema
	}
	canonical := make(Schema, len(s))
	defs := make(fields, len(s))
	for id, decl := range s {
		name, d := parseType(strings.TrimSpace(decl))
		if id == "" || d.kind == 0 {
			return nil, nil, fmt.Errorf("%w: field %q", ErrInvalidSchema, id)
		}
		canonical[id], defs[id] = name, d
	}
	return canonical, defs, nil
}

func parseType(decl string) (string, definition) {
	name, args, params := strings.Cut(decl, "(")
	name = strings.ToUpper(strings.TrimSpace(name))
	if !params {
		switch name {
		case "TEXT":
			return name, definition{kind: TypeText}
		case "INTEGER":
			return name, definition{kind: TypeInteger}
		case "BOOLEAN":
			return name, definition{kind: TypeBoolean}
		case "BLOB":
			return name, definition{kind: TypeBlob}
		case "JSON":
			return name, definition{kind: TypeJSON}
		case "REAL":
			return name, definition{kind: TypeReal}
		case "DATETIME":
			return name, definition{kind: TypeDateTime}
		}
		return "", definition{}
	}
	args, ok := strings.CutSuffix(args, ")")
	if !ok {
		return "", definition{}
	}
	switch name {
	case "VECTOR8", "VECTOR16", "VECTOR32":
		// Keep packed and base64 lengths representable even on 32-bit targets.
		n, err := strconv.ParseUint(strings.TrimSpace(args), 10, 28)
		if err == nil && n > 0 {
			d := definition{dims: int(n)}
			switch name {
			case "VECTOR8":
				d.kind, d.size = TypeVector8, 4+d.dims
			case "VECTOR16":
				d.kind, d.size = TypeVector16, 2*d.dims
			case "VECTOR32":
				d.kind, d.size = TypeVector32, 4*d.dims
			}
			return fmt.Sprintf("%s(%d)", name, n), d
		}
	case "ENUM":
		return parseEnum(args)
	}
	return "", definition{}
}

func parseEnum(args string) (string, definition) {
	d := definition{kind: TypeEnum, ids: make(map[string]int)}
	var quoted []string
	for {
		args = strings.TrimSpace(args)
		if len(args) == 0 || args[0] != '\'' {
			return "", definition{}
		}
		end := 1
		for end < len(args) {
			if args[end] != '\'' {
				end++
				continue
			}
			if end+1 == len(args) || args[end+1] != '\'' {
				break
			}
			end += 2
		}
		if end == len(args) {
			return "", definition{}
		}
		label := strings.ReplaceAll(args[1:end], "''", "'")
		if _, exists := d.ids[label]; exists || !utf8.ValidString(label) {
			return "", definition{}
		}
		d.ids[label] = len(d.labels)
		d.labels = append(d.labels, label)
		quoted = append(quoted, args[:end+1])
		args = strings.TrimSpace(args[end+1:])
		if args == "" {
			return "ENUM(" + strings.Join(quoted, ",") + ")", d
		}
		if args[0] != ',' {
			return "", definition{}
		}
		args = args[1:]
	}
}

func (d definition) validIndex(n float64) bool {
	return n >= 0 && n < float64(len(d.labels)) && n == math.Trunc(n)
}
