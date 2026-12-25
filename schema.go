package table

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Schema maps field IDs to TEXT, REAL, INTEGER, BOOLEAN, DATETIME, BLOB,
// JSON, VECTOR8(n), VECTOR16(n) or VECTOR32(n).
// Type names ignore case. Use a column CHECK or shorthand such as
// "TEXT IN ('a','b')" and "INTEGER >= 0". Missing fields are allowed.
// Double a single quote inside a label to escape it.
type Schema map[string]string

type definition struct {
	kind   Type
	check  predicate
	stored string // Original declaration for legacy enum and vector hashes.
	labels []string
	ids    map[string]int
	dims   int
	size   int // Packed byte width. Variable-length binary fields use zero.
}

type fields map[string]definition

func (s Schema) compile() (Schema, fields, error) {
	return s.compileWith(parseColumn)
}

func (s Schema) compileWith(parse func(string, string) (string, definition)) (Schema, fields, error) {
	if len(s) == 0 {
		return nil, nil, ErrInvalidSchema
	}
	canonical := make(Schema, len(s))
	defs := make(fields, len(s))
	for id, decl := range s {
		name, d := parse(id, decl)
		if id == "" || d.kind == 0 {
			return nil, nil, fmt.Errorf("%w: field %q", ErrInvalidSchema, id)
		}
		canonical[id], defs[id] = name, d
	}
	return canonical, defs, nil
}

// Persisted aliases are read-only. Keep the original hash spelling for
// preexisting WAL entries and segments, but expose the current type name.
func storedColumn(id, decl string) (string, definition) {
	switch {
	case decl == "NUMBER":
		return parseType(legacyNames[TypeReal])
	case decl == "DATE":
		return parseType(legacyNames[TypeDateTime])
	case strings.HasPrefix(decl, "ENUM("):
		name, d := parseColumn(id, "TEXT IN "+decl[len("ENUM"):])
		if d.kind != dictionaryText {
			return "", definition{}
		}
		d.stored = decl
		return name, d
	case strings.HasPrefix(decl, "VECTOR("):
		name, d := parseColumn(id, "VECTOR32"+decl[len("VECTOR"):])
		d.stored = strings.Replace(name, "VECTOR32(", "VECTOR(", 1)
		return name, d
	}
	return parseColumn(id, decl)
}

// The original schema format stored just these three scalar type codes.
var legacyNames = map[Type]string{TypeText: "TEXT", TypeReal: "REAL", TypeDateTime: "DATETIME"}

// The encoded value bound is fixed + scale * MaxValueBytes. JSON has no
// scalar CHECK input. A dictionary column starts out as ordinary TEXT.
var scalarTypes = map[string]struct {
	kind         Type
	checkKind    string
	fixed, scale int64
}{
	"TEXT":     {TypeText, "text", 2, 6},
	"INTEGER":  {TypeInteger, "integer", 20, 0},
	"REAL":     {TypeReal, "number", 327, 0},
	"BOOLEAN":  {TypeBoolean, "boolean", 5, 0},
	"DATETIME": {TypeDateTime, "date", 32, 0},
	"BLOB":     {TypeBlob, "blob", 30, 1},
	"JSON":     {TypeJSON, "", 0, 1},
}

func parseType(decl string) (string, definition) {
	name, args, params := strings.Cut(decl, "(")
	name = strings.ToUpper(strings.TrimSpace(name))
	if !params {
		if scalar, ok := scalarTypes[name]; ok {
			return name, definition{kind: scalar.kind}
		}
		return "", definition{}
	}
	args, ok := strings.CutSuffix(args, ")")
	if !ok || !strings.HasPrefix(name, "VECTOR") {
		return "", definition{}
	}
	// Keep packed and base64 lengths representable even on 32-bit targets.
	n, err := strconv.ParseUint(strings.TrimSpace(args), 10, 28)
	if err != nil || n == 0 {
		return "", definition{}
	}
	d := definition{dims: int(n)}
	switch name {
	case "VECTOR8":
		d.kind, d.size = TypeVector8, 4+d.dims
	case "VECTOR16":
		d.kind, d.size = TypeVector16, 2*d.dims
	case "VECTOR32":
		d.kind, d.size = TypeVector32, 4*d.dims
	default:
		return "", definition{}
	}
	return fmt.Sprintf("%s(%d)", name, n), d
}

func (d definition) validIndex(n float64) bool {
	return n >= 0 && n < float64(len(d.labels)) && n == math.Trunc(n)
}

// rowSizeLimit bounds a merged row using its immutable schema and per-value cap.
// JSON escaping can expand each key or text byte sixfold; fixed-point float64
// formatting needs up to 327 bytes, and dates need up to 32 including quotes.
func rowSizeLimit(schema Schema, maxValueBytes int) int64 {
	switch {
	case maxValueBytes <= 0:
		return 0
	case int64(maxValueBytes) > (math.MaxInt64-2)/6:
		return math.MaxInt64
	}
	size := int64(2 + 11) // Braces plus optional binary tag and length.
	for id, kind := range schema {
		base, _, _ := strings.Cut(kind, " CHECK (")
		// A vector stores its packed bytes plus a decimal offset.
		valueSize := 20 + int64(maxValueBytes)
		if scalar, ok := scalarTypes[base]; ok {
			valueSize = scalar.fixed + scalar.scale*int64(maxValueBytes)
		}
		if int64(len(id)) > (math.MaxInt64-4-valueSize)/6 {
			return math.MaxInt64
		}
		fieldSize := 6*int64(len(id)) + 4 + valueSize
		if fieldSize > math.MaxInt64-size {
			return math.MaxInt64
		}
		size += fieldSize
	}
	return size
}
