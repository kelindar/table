package table

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math"
	"reflect"
)

// Keep the full signed range on both sides of the API, including values
// that cannot round-trip through a float64.
func integerValue(input any) (int64, bool) {
	v := reflect.ValueOf(input)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n := v.Uint()
		return int64(n), n <= math.MaxInt64
	default:
		return 0, false
	}
}

func integerAs[T any](n int64) (out T, ok bool) {
	if exact, ok := any(n).(T); ok {
		return exact, true
	}
	v := reflect.ValueOf(&out).Elem()
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if !v.OverflowInt(n) {
			v.SetInt(n)
			return out, true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if n >= 0 && !v.OverflowUint(uint64(n)) {
			v.SetUint(uint64(n))
			return out, true
		}
	}
	return out, false
}

// Sort keys for stable equality, preserving numeric literals without
// converting large integers or high-precision decimals to float64.
func jsonCell[Raw ~string | ~[]byte](raw Raw) (cell, bool) {
	compact, err := jsontext.AppendFormat(nil, raw, jsontext.ReorderRawObjects(true))
	if err != nil {
		return cell{}, false
	}
	return cell{Type: TypeJSON, Text: string(compact)}, true
}

func jsonInput(input any) (cell, bool) {
	switch v := input.(type) {
	case jsontext.Value:
		return jsonCell(v)
	case []byte:
		return jsonCell(v)
	default:
		raw, err := jsonv2.Marshal(input)
		if err != nil {
			return cell{}, false
		}
		return jsonCell(raw)
	}
}

func jsonAs[T any](s string) (T, bool) {
	var zero T
	switch any(zero).(type) {
	case []byte:
		return any([]byte(s)).(T), true
	case jsontext.Value, nil:
		v, ok := any(jsontext.Value(s)).(T)
		return v, ok
	}
	var out T
	if jsonv2.Unmarshal([]byte(s), &out) != nil {
		return zero, false
	}
	return out, true
}
