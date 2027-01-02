package codec

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"math"
	"reflect"
)

// Integer accepts signed and unsigned integers in the int64 range.
func Integer(input any) (int64, bool) {
	v := reflect.ValueOf(input)
	switch k := v.Kind(); {
	case k >= reflect.Int && k <= reflect.Int64:
		return v.Int(), true
	case k >= reflect.Uint && k <= reflect.Uint64:
		n := v.Uint()
		return int64(n), n <= math.MaxInt64
	default:
		return 0, false
	}
}

// IntegerAs converts an int64 to the requested integer type without truncation.
func IntegerAs[T any](n int64) (out T, ok bool) {
	if exact, ok := any(n).(T); ok {
		return exact, true
	}
	ok = SetInteger(&out, n)
	return out, ok
}

// SetInteger assigns an exact integer to a typed destination, leaving it untouched on overflow.
func SetInteger(ptr any, n int64) bool {
	v := reflect.ValueOf(ptr).Elem()
	switch k := v.Kind(); {
	case k >= reflect.Int && k <= reflect.Int64 && !v.OverflowInt(n):
		v.SetInt(n)
	case k >= reflect.Uint && k <= reflect.Uint64 && n >= 0 && !v.OverflowUint(uint64(n)):
		v.SetUint(uint64(n))
	default:
		return false
	}
	return true
}

// NormalizeJSON sorts keys for stable equality, preserving numeric literals without
// converting large integers or high-precision decimals to float64.
func NormalizeJSON[Raw ~string | ~[]byte](raw Raw) (string, bool) {
	compact, err := jsontext.AppendFormat(nil, raw, jsontext.ReorderRawObjects(true))
	if err != nil {
		return "", false
	}
	return string(compact), true
}

// EncodeJSON accepts raw JSON bytes or marshals a Go value.
func EncodeJSON(input any) (string, bool) {
	switch v := input.(type) {
	case jsontext.Value:
		return NormalizeJSON(v)
	case []byte:
		return NormalizeJSON(v)
	default:
		raw, err := jsonv2.Marshal(input)
		if err != nil {
			return "", false
		}
		return NormalizeJSON(raw)
	}
}

// DecodeJSON returns owned JSON bytes or decodes into the requested type.
func DecodeJSON[T any](s string) (T, bool) {
	var zero T
	switch any(zero).(type) {
	case []byte:
		v, ok := any([]byte(s)).(T)
		return v, ok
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

// ExactReal guards the round trip because MaxInt64 rounds up to 2^63,
// which can saturate back to MaxInt64 on some architectures.
func ExactReal(i int64) bool {
	return float64(i) < 1<<63 && int64(float64(i)) == i
}

// ExactInteger reports whether a real has an identical signed integer.
func ExactInteger(f float64) bool {
	return f >= -1<<63 && f < 1<<63 && float64(int64(f)) == f
}
