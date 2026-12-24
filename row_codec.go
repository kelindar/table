package table

import (
	"encoding/base64"
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/sjson"
)

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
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
