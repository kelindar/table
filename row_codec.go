package table

import (
	"encoding/json/jsontext"
	"errors"
	"math"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/sjson"
)

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
	if value.Type == TypeNumber || value.Type == TypeEnum {
		number := strconv.AppendFloat(nil, value.Number, 'f', -1, 64)
		return sjson.SetRawBytesOptions(raw, jsonPath(field), number, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	if value.Type == TypeVector {
		return sjson.SetBytesOptions(raw, jsonPath(field), value.Text, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	return sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

func decompressRowPayload(payload []byte, maxBytes int64) ([]byte, error) {
	raw, err := codec.Decompress(payload, maxBytes)
	switch {
	case errors.Is(err, codec.ErrTooLarge):
		return nil, ErrTooLarge
	case err != nil:
		return nil, err
	case len(raw) == 0 || jsontext.Value(raw).Kind() != '{':
		return nil, ErrInvalidValue
	}
	return raw, nil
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
	size := int64(2)
	for id, kind := range schema {
		var valueSize int64
		switch kind {
		case "NUMBER":
			valueSize = 327
		case "DATE":
			valueSize = 32
		case "TEXT":
			valueSize = 2 + 6*int64(maxValueBytes)
		default:
			// Base64 vectors need no escaping. Enum indices fit in 20 digits.
			valueSize = max(20, 2+int64(maxValueBytes))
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
