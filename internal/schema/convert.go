package schema

import (
	"encoding/base64"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/gjson"
)

// BinaryField returns borrowed packed bytes or decodes a legacy vector.
func BinaryField(value gjson.Result, d Definition, data []byte) ([]byte, bool) {
	if d.Kind == Vector32 && d.Stored != "" && value.Type == gjson.String {
		c, ok := binaryJSON(value.String(), d)
		return []byte(c.Text), ok
	}
	span, ok := codec.BinaryRange(value, d.Size, data)
	if !ok {
		return nil, false
	}
	return data[span.Offset+span.Header : span.Offset+span.Size], true
}

// ReadCell resolves dictionary indices and copies text before its row buffer is reused.
func ReadCell(d Definition, input gjson.Result, data []byte) (Cell, bool) {
	c, ok := StoredCell(input, d, data)
	if c.Type == Text {
		c.Text = strings.Clone(c.Text)
	}
	return d.Resolve(c), ok
}

// StoredCell reads stored data, retaining dictionary codes and borrowing text and JSON.
func StoredCell(value gjson.Result, d Definition, data []byte) (Cell, bool) {
	if d.Kind.Binary() {
		raw, ok := BinaryField(value, d, data)
		return Cell{Type: d.Kind, Text: string(raw)}, ok
	}
	if d.Kind == JSON {
		return Cell{Type: JSON, Text: value.Raw}, value.Exists()
	}
	if d.Kind == Dictionary {
		n := value.Float()
		if value.Type != gjson.Number || !d.ValidIndex(n) {
			return Cell{}, false
		}
		return Cell{Type: Dictionary, Number: n}, true
	}
	return CellFromGJSON(value, d)
}

// ReadReal reads a finite JSON number.
func ReadReal(input gjson.Result) (float64, bool) {
	if input.Type != gjson.Number {
		return 0, false
	}
	return finite(input.Num)
}

// ReadInteger reads an exact signed decimal integer.
func ReadInteger(input gjson.Result) (int64, bool) {
	if input.Type != gjson.Number {
		return 0, false
	}
	n, err := strconv.ParseInt(input.Raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// ReadBool accepts only JSON true and false.
func ReadBool(input gjson.Result) (bool, bool) {
	return input.Type == gjson.True, input.Type == gjson.True || input.Type == gjson.False
}

// CellFromGJSON converts a parsed JSON field, borrowing string values.
func CellFromGJSON(value gjson.Result, d Definition) (Cell, bool) {
	switch {
	case d.Kind == JSON:
		text, ok := codec.NormalizeJSON(value.Raw)
		return Cell{Type: JSON, Text: text}, ok
	case d.Kind == Integer:
		n, ok := ReadInteger(value)
		return Cell{Type: Integer, Integer: n}, ok
	case d.Kind == Real:
		n, ok := ReadReal(value)
		return Cell{Type: Real, Number: n}, ok
	case d.Kind == Boolean:
		return boolCell(ReadBool(value))
	case value.Type != gjson.String:
		return Cell{}, false
	case d.Kind.Binary():
		return binaryJSON(value.Str, d)
	case d.Kind == Text, d.Kind == Dictionary:
		return d.TextCell(value.Str)
	case d.Kind == DateTime:
		date, err := time.Parse(time.RFC3339Nano, value.Str)
		if err == nil {
			return DateCell(date)
		}
	}
	return Cell{}, false
}

// CellFrom converts a user value to its declared column type.
func CellFrom(input any, d Definition) (Cell, bool) {
	kind := d.Kind
	if kind == JSON {
		text, ok := codec.EncodeJSON(input)
		return Cell{Type: JSON, Text: text}, ok
	}
	if raw, ok := input.(jsontext.Value); ok {
		return cellFromJSON(raw, d)
	}

	switch kind {
	case Integer:
		n, ok := codec.Integer(input)
		return Cell{Type: kind, Integer: n}, ok
	case Boolean:
		b, ok := input.(bool)
		return boolCell(b, ok)
	case Blob:
		b, ok := input.([]byte)
		return Cell{Type: kind, Text: string(b)}, ok
	case Text, Dictionary:
		return d.TextCell(input)
	case Vector8, Vector16, Vector32:
		text, ok := kind.VectorWidth().Encode(input, d.Dims)
		return Cell{Type: kind, Text: text}, ok
	case Real:
		value, ok := numberValue(input)
		return Cell{Type: kind, Number: value}, ok
	case LegacyVector, JSON:
		return Cell{}, false
	case DateTime:
		if value, ok := input.(time.Time); ok {
			return DateCell(value)
		}
	}
	return Cell{}, false
}

func boolCell(value, ok bool) (Cell, bool) {
	c := Cell{Type: Boolean}
	if value {
		c.Integer = 1
	}
	return c, ok
}

func cellFromJSON(raw jsontext.Value, d Definition) (Cell, bool) {
	switch {
	case !raw.IsValid() || raw.Kind() == 'n':
		return Cell{}, false
	case d.Kind != DateTime:
		return CellFromGJSON(gjson.ParseBytes(raw), d)
	}

	// JSON date decoding rejects timestamps accepted by time.Parse.
	var value time.Time
	if jsonv2.Unmarshal(raw, &value) == nil {
		return DateCell(value)
	}
	return Cell{}, false
}

func numberValue(input any) (float64, bool) {
	switch value := input.(type) {
	case float64:
		return finite(value)
	case float32:
		return finite(float64(value))
	case int:
		return exactInt(int64(value))
	case int8, int16, int32, uint8, uint16, uint32:
		// All narrow integers fit in both int64 and the float64 mantissa.
		n, ok := codec.Integer(value)
		return float64(n), ok
	case int64:
		return exactInt(value)
	case uint:
		return exactUint(uint64(value))
	case uint64:
		return exactUint(value)
	default:
		return 0, false
	}
}

func finite(value float64) (float64, bool) {
	return value, !math.IsNaN(value) && !math.IsInf(value, 0)
}

func exactInt(value int64) (float64, bool) {
	converted := float64(value)
	return converted, converted >= -0x1p63 && converted < 0x1p63 && int64(converted) == value
}

func exactUint(value uint64) (float64, bool) {
	converted := float64(value)
	return converted, converted < 0x1p64 && uint64(converted) == value
}

func binaryJSON(s string, d Definition) (Cell, bool) {
	if d.Size > 0 && len(s) != base64.StdEncoding.EncodedLen(d.Size) {
		return Cell{}, false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return Cell{}, false
	}
	c := Cell{Type: d.Kind, Text: codec.Borrow(raw)}
	if d.Size > 0 && !d.Kind.VectorWidth().Valid(c.Text, d.Dims) {
		return Cell{}, false
	}
	return c, true
}

// ValidEdit normalizes legacy vectors in place before validating a replayed edit.
func ValidEdit(field Definition, value *Cell, maxBytes int) bool {
	if value.Type == LegacyVector {
		if field.Kind != Vector32 || field.Stored == "" || value.Number != 0 || value.Integer != 0 {
			return false
		}
		decoded, ok := binaryJSON(value.Text, field)
		if !ok {
			return false
		}
		*value = decoded
	}
	return ValidValue(field, *value, maxBytes)
}

// ValidValue checks the wire representation, column constraints and size limit.
func ValidValue(field Definition, value Cell, maxBytes int) bool {
	if value.Type != field.Kind || !field.Accepts(value) {
		return false
	}
	switch value.Type {
	case Dictionary, Real:
		if value.Text != "" || value.Integer != 0 {
			return false
		}
		if value.Type == Dictionary {
			return field.ValidIndex(value.Number)
		}
		_, ok := finite(value.Number)
		return ok
	case Text, Blob, JSON, Vector8, Vector16, Vector32:
		return value.Number == 0 && value.Integer == 0 && field.validBytes(value.Text, maxBytes)
	case DateTime, Integer, Boolean:
		return value.validInteger()
	case LegacyVector:
		return false
	}
	return false
}

func (c Cell) validInteger() bool {
	if c.Type == Boolean && (c.Integer < 0 || c.Integer > 1) {
		return false
	}
	return c.Text == "" && c.Number == 0
}

func (d Definition) validBytes(s string, maxBytes int) bool {
	if maxBytes > 0 && len(s) > maxBytes {
		return false
	}
	switch {
	case d.Kind == Text:
		return utf8.ValidString(s)
	case d.Kind == JSON:
		normalized, ok := codec.NormalizeJSON(s)
		return ok && normalized == s
	case d.Size > 0:
		return d.Kind.VectorWidth().Valid(s, d.Dims)
	}
	return true
}
