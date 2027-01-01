// Package schema compiles column declarations and their storage constraints.
package schema

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/zeebo/xxh3"
)

// ErrInvalid reports missing or malformed column declarations.
var ErrInvalid = errors.New("table: invalid schema")

// Definition holds the compiled constraints and storage layout of a column.
type Definition struct {
	Kind   Type
	check  predicate
	Labels []string
	IDs    map[string]int
	Dims   int
	Size   int // Packed byte width. Variable-length binary fields use zero.
}

// Compile validates declarations and returns canonical names and immutable definitions.
func Compile(s map[string]string) (map[string]string, map[string]Definition, error) {
	if len(s) == 0 {
		return nil, nil, ErrInvalid
	}
	canonical := make(map[string]string, len(s))
	defs := make(map[string]Definition, len(s))
	for id, decl := range s {
		name, d := parseColumn(id, decl)
		if id == "" || d.Kind == 0 {
			return nil, nil, fmt.Errorf("%w: field %q", ErrInvalid, id)
		}
		canonical[id], defs[id] = name, d
	}
	return canonical, defs, nil
}

// The encoded value bound is fixed + scale * MaxValueBytes. JSON has no
// scalar CHECK input. A dictionary column starts out as ordinary TEXT.
var scalarTypes = map[string]struct {
	kind         Type
	checkKind    string
	fixed, scale int64
}{
	"TEXT":     {Text, "text", 2, 6},
	"INTEGER":  {Integer, "integer", 20, 0},
	"REAL":     {Real, "number", 327, 0},
	"BOOLEAN":  {Boolean, "boolean", 5, 0},
	"DATETIME": {DateTime, "date", 32, 0},
	"BLOB":     {Blob, "blob", 30, 1},
	"JSON":     {JSON, "", 0, 1},
}

func parseType(decl string) (string, Definition) {
	if scalar, ok := scalarTypes[decl]; ok {
		return decl, Definition{Kind: scalar.kind}
	}
	name, args, params := strings.Cut(decl, "(")
	name = strings.ToUpper(strings.TrimSpace(name))
	if !params {
		if scalar, ok := scalarTypes[name]; ok {
			return name, Definition{Kind: scalar.kind}
		}
		return "", Definition{}
	}
	args, ok := strings.CutSuffix(args, ")")
	if !ok || !strings.HasPrefix(name, "VECTOR") {
		return "", Definition{}
	}
	// Keep packed and base64 lengths representable even on 32-bit targets.
	n, err := strconv.ParseUint(strings.TrimSpace(args), 10, 28)
	if err != nil || n == 0 {
		return "", Definition{}
	}
	d := Definition{Dims: int(n)}
	switch name {
	case "VECTOR8":
		d.Kind = Vector8
	case "VECTOR16":
		d.Kind = Vector16
	case "VECTOR32":
		d.Kind = Vector32
	case "VECTOR4":
		d.Kind = Vector4
	default:
		return "", Definition{}
	}
	d.Size = d.Kind.VectorWidth().Size(d.Dims)
	return fmt.Sprintf("%s(%d)", name, n), d
}

// ValidIndex checks a stored dictionary code before indexing the labels.
func (d Definition) ValidIndex(n float64) bool {
	return n >= 0 && n < float64(len(d.Labels)) && n == math.Trunc(n)
}

// RowSizeLimit bounds a merged row using its immutable schema and per-value cap.
// JSON escaping can expand each key or text byte sixfold; fixed-point float64
// formatting needs up to 327 bytes, and dates need up to 32 including quotes.
func RowSizeLimit(schema map[string]string, maxValueBytes int) int64 {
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

// Hash computes the storage identity of a new canonical schema.
func Hash(schema map[string]string) uint64 {
	ids := make([]string, 0, len(schema))
	size := binary.MaxVarintLen64
	for id, decl := range schema {
		ids = append(ids, id)
		size += len(id) + len(decl) + 3
	}
	sort.Strings(ids)
	// Preserve the binary string slice followed by a type code or a
	// zero-prefixed declaration for each column, in the same sorted order.
	payload := binary.AppendUvarint(make([]byte, 0, size), uint64(len(ids)))
	for _, id := range ids {
		payload = binary.AppendUvarint(payload, uint64(len(id)))
		payload = append(payload, id...)
	}
	for _, id := range ids {
		decl := schema[id]
		if kind := scalarTypes[decl].kind; kind == Text || kind == Real || kind == DateTime {
			payload = append(payload, byte(kind))
			continue
		}

		payload = append(payload, 0)
		payload = binary.AppendUvarint(payload, uint64(len(decl)))
		payload = append(payload, decl...)
	}
	return xxh3.Hash(payload)
}
