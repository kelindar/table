package schema

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math"
	"strconv"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/simd"
)

// Type identifies the type accepted by a field.
type Type uint8

const (
	// Text accepts text values.
	Text Type = iota + 1
	// Real accepts numeric values.
	Real
	// DateTime accepts time.Time values.
	DateTime
	// Dictionary stores a TEXT IN label index (wire type 4).
	Dictionary
	_ // Retired Base64 vector.
	// Integer stores signed 64-bit integers.
	Integer
	// Boolean stores true and false.
	Boolean
	// JSON stores a single JSON value.
	JSON
)

// Packed field kinds reserve the high bit. The row codec only needs
// this flag and the byte width from the compiled Definition.
const binaryType Type = 0x80

const (
	_ Type = binaryType + iota // Retired per-row INT8.
	// Vector16 stores IEEE binary16 components.
	Vector16
	_ // Retired binary32.
	// Blob stores variable-length byte strings.
	Blob
	// Vector4 stores GGML Q4_0 blocks.
	Vector4
	// Vector8 stores GGML Q8_0 blocks.
	Vector8
)

// Binary reports whether the value uses a packed payload.
func (kind Type) Binary() bool { return kind&binaryType != 0 }

// VectorWidth returns the packed component width, or zero for other types.
func (kind Type) VectorWidth() codec.Vector {
	switch kind {
	case Vector8:
		return 8
	case Vector16:
		return 16
	case Vector4:
		return 4
	case Text, Real, DateTime, Dictionary, Integer, Boolean, JSON, Blob:
	}
	return 0
}

// Cell is the typed value carried by a staged edit or mutation.
type Cell struct {
	Type    Type    // The active value type.
	Text    string  // Text, compact JSON or immutable packed bytes for binary fields.
	Number  float64 // Number or zero-based dictionary index.
	Integer int64   // Integer, boolean (0/1), or Unix nanoseconds.
}

// Resolve replaces a dictionary code with its text label.
func (d Definition) Resolve(value Cell) Cell {
	if value.Type == Dictionary {
		return Cell{Type: Text, Text: d.Labels[int(value.Number)]}
	}
	return value
}

// TextCell encodes text or looks up a dictionary label.
func (d Definition) TextCell(input any) (Cell, bool) {
	value, ok := input.(string)
	if !ok {
		return Cell{}, false
	}
	if d.Kind == Text {
		return Cell{Type: Text, Text: value}, true
	}
	index, ok := d.IDs[value]
	return Cell{Type: Dictionary, Number: float64(index)}, ok
}

// DateCell rejects timestamps outside the signed nanosecond range.
func DateCell(t time.Time) (Cell, bool) {
	n := t.UnixNano()
	return Cell{Type: DateTime, Integer: n}, time.Unix(0, n).Equal(t)
}

// As converts to the requested representation, including the native Go
// value for interface destinations.
func (value Cell) As[T any](dims int) (out T, ok bool) {
	switch _, raw := any(out).(jsontext.Value); {
	case value.Type == JSON:
		return codec.DecodeJSON[T](value.Text)
	case value.Type.Binary():
		return binaryAs[T](value, dims)
	case raw:
		data, err := jsonv2.Marshal(value.Value())
		out, ok = any(jsontext.Value(data)).(T)
		return out, ok && err == nil
	case value.Type == Integer:
		return codec.IntegerAs[T](value.Integer)
	case value.Type == Real:
		if n, ok := any(value.Number).(T); ok {
			return n, true
		}
		return numberAs[T](value.Number)
	case value.Type == DateTime:
		if _, nanos := any(out).(int64); nanos {
			out, ok = any(value.Integer).(T)
			return out, ok
		}
		out, ok = any(time.Unix(0, value.Integer).UTC()).(T)
	case value.Type == Boolean:
		out, ok = any(value.Integer == 1).(T)
	case value.Type == Text:
		out, ok = any(value.Text).(T)
	}
	return out, ok
}

// Return packed bytes for JSON, decoded vectors for ordinary reads.
func binaryAs[T any](value Cell, dims int) (out T, ok bool) {
	if _, raw := any(out).(jsontext.Value); raw {
		out, ok = any(jsontext.Value(simd.Base64JSON(value.Text))).(T)
		return out, ok
	}
	if value.Type == Blob {
		switch any(out).(type) {
		case []byte, nil:
			out, ok = any([]byte(value.Text)).(T)
		}
		return out, ok
	}
	if dims <= 0 {
		return out, false
	}
	switch any(out).(type) {
	case simd.Packed:
		out, ok = any(value.Type.VectorWidth().Packed([]byte(value.Text), dims)).(T)
	case []float32, nil:
		out, ok = any(value.Type.VectorWidth().Packed([]byte(value.Text), dims).Decode(nil)).(T)
	}
	return out, ok
}

func numberAs[T any](value float64) (out T, ok bool) {
	switch any(out).(type) {
	case float32:
		n := float32(value)
		out, ok = any(n).(T)
		return out, ok && float64(n) == value
	case uint:
		n, valid := unsignedNumber(value, strconv.IntSize)
		out, ok = any(uint(n)).(T)
		return out, ok && valid
	case uint64:
		n, valid := unsignedNumber(value, 64)
		out, ok = any(n).(T)
		return out, ok && valid
	case int, int8, int16, int32, int64, uint8, uint16, uint32:
		// All smaller integer destinations fit through a signed 64-bit value.
		if value >= -0x1p63 && value < 0x1p63 && math.Trunc(value) == value {
			return codec.IntegerAs[T](int64(value))
		}
	}
	return out, ok
}

func unsignedNumber(value float64, bits int) (uint64, bool) {
	if math.Trunc(value) != value || value < 0 || value >= math.Ldexp(1, bits) {
		return 0, false
	}
	return uint64(value), true
}

// Value returns a resolved scalar or blob. Vector reads use As with the declared dimensions.
func (value Cell) Value() any {
	v, _ := value.As[any](0)
	return v
}
