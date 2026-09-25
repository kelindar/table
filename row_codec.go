package table

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"

	"github.com/kelindar/table/internal/codec"
)

func encodeRowPayload(fields map[string]stampedValue) ([]byte, error) {
	values := make(map[string]any, len(fields))
	for field, value := range fields {
		values[field] = dynamicValue(value.Value)
	}
	raw, err := jsonv2.Marshal(values)
	if err != nil {
		return nil, fmt.Errorf("table: encode row: %w", err)
	}
	payload := codec.Compress(raw)
	return payload, nil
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
