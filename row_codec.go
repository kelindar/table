package table

import (
	"encoding/base64"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/sjson"
)

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
	if value.Type == TypeText {
		if out := patchPlainText(raw, field, value.Text); out != nil {
			return out, nil
		}
	}
	if value.Type == TypeJSON {
		return sjson.SetRawBytesOptions(raw, jsonPath(field), []byte(value.Text), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	if value.Type == TypeReal || value.Type == dictionaryText {
		number := strconv.AppendFloat(nil, value.Number, 'f', -1, 64)
		return sjson.SetRawBytesOptions(raw, jsonPath(field), number, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	if value.Type.binary() {
		return sjson.SetBytesOptions(raw, jsonPath(field), base64.StdEncoding.EncodeToString([]byte(value.Text)), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	return sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

// patchPlainText writes directly into an owned compact object. A nil result
// leaves raw untouched for SJSON to handle escaping or other layouts.
func patchPlainText(raw []byte, field, text string) []byte {
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' || (len(raw) > 2 && raw[1] != '"') ||
		field == "" || !simd.PlainJSON(field) || !simd.PlainJSON(text) {
		return nil
	}
	if len(raw) > 2 {
		if old := lookupJSON(raw, field); old.Exists() {
			start, end := old.Index, old.Index+len(old.Raw)
			if start <= 0 || end >= len(raw) {
				return nil
			}
			// Move the suffix before writing the new value. The ranges may overlap.
			delta := len(text) + 2 - len(old.Raw)
			size := len(raw) + delta
			if delta > 0 {
				raw = slices.Grow(raw, delta)[:size]
			}
			copy(raw[end+delta:], raw[end:])
			raw[start] = '"'
			copy(raw[start+1:], text)
			raw[start+1+len(text)] = '"'
			return raw[:size]
		}
		raw[len(raw)-1] = ','
	} else {
		raw = raw[:1]
	}
	out := slices.Grow(raw, len(field)+len(text)+6)
	out = append(out, '"')
	out = append(out, field...)
	out = append(out, `":"`...)
	out = append(out, text...)
	return append(out, `"}`...)
}

func decompressRowPayload(payload []byte, maxBytes int64) (rowPayload, error) {
	var buf rowBuffer
	return buf.unpack(payload, maxBytes)
}

// rowBuffer owns scratch space. The next unpack invalidates both row sections.
type rowBuffer []byte

func (buf *rowBuffer) unpack(payload []byte, maxBytes int64) (rowPayload, error) {
	raw, err := codec.DecompressInto(*buf, payload, maxBytes)
	switch {
	case errors.Is(err, codec.ErrTooLarge):
		return rowPayload{}, ErrTooLarge
	case err != nil:
		return rowPayload{}, err
	}
	*buf = raw
	return splitRow(raw)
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
		var valueSize int64
		base, _, _ := strings.Cut(kind, " CHECK (")
		switch base {
		case "INTEGER":
			valueSize = 20
		case "BOOLEAN":
			valueSize = 5
		case "JSON":
			valueSize = int64(maxValueBytes)
		case "BLOB":
			valueSize = 30 + int64(maxValueBytes)
		case "REAL":
			valueSize = 327
		case "DATETIME":
			valueSize = 32
		case "TEXT":
			valueSize = 2 + 6*int64(maxValueBytes)
		default:
			// A binary field stores its bytes plus a decimal offset.
			valueSize = 20 + int64(maxValueBytes)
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
