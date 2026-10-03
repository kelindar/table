package table

import (
	"encoding/json/jsontext"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/sjson"
)

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
	if value.Type == TypeNumber {
		number := strconv.AppendFloat(nil, value.Number, 'f', -1, 64)
		return sjson.SetRawBytesOptions(raw, jsonPath(field), number, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	}
	return sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

func decompressRowPayload(payload []byte, maxBytes int64) ([]byte, error) {
	raw, err := codec.Decompress(payload)
	switch {
	case err != nil:
		return nil, err
	case maxBytes > 0 && int64(len(raw)) > maxBytes:
		return nil, ErrTooLarge
	case len(raw) == 0 || jsontext.Value(raw).Kind() != '{':
		return nil, ErrInvalidValue
	}
	return raw, nil
}
