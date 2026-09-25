package table

import (
	"encoding/json/jsontext"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/sjson"
)

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
	return sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

func decompressRowPayload(payload []byte, maxBytes int64) ([]byte, error) {
	raw, err := codec.Decompress(payload)
	if err != nil {
		return nil, err
	}
	if maxBytes > 0 && int64(len(raw)) > maxBytes {
		return nil, ErrTooLarge
	}
	if len(raw) == 0 || jsontext.Value(raw).Kind() != '{' {
		return nil, ErrInvalidValue
	}
	return raw, nil
}
