package codec

import (
	"encoding/json/jsontext"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInteger(t *testing.T) {
	type count uint16
	for _, tc := range []struct {
		input any
		want  int64
		valid bool
	}{
		{int8(-1), -1, true}, {count(5), 5, true}, {uint64(math.MaxInt64), math.MaxInt64, true},
		{uint64(math.MaxInt64) + 1, 0, false}, {1.5, 0, false}, {nil, 0, false},
	} {
		got, ok := Integer(tc.input)
		assert.Equal(t, tc.valid, ok)
		if ok {
			assert.Equal(t, tc.want, got)
		}
	}
	n, ok := IntegerAs[int64](math.MinInt64)
	assert.True(t, ok)
	assert.Equal(t, int64(math.MinInt64), n)
	for _, v := range []int64{-129, -128, -1, 0, 127, 128, 65535, 65536} {
		i, ok := IntegerAs[int8](v)
		assert.Equal(t, int64(int8(v)) == v, ok)
		if ok {
			assert.Equal(t, v, int64(i))
		}
		u, ok := IntegerAs[count](v)
		assert.Equal(t, int64(count(v)) == v, ok)
		if ok {
			assert.Equal(t, v, int64(u))
		}
	}
	_, ok = IntegerAs[float64](1)
	assert.False(t, ok)
}

func TestJSONValues(t *testing.T) {
	const raw = `{ "z":1, "a":9007199254740993 }`
	const sorted = `{"a":9007199254740993,"z":1}`
	fields := map[string]int64{"a": 9007199254740993, "z": 1}
	for _, v := range []any{jsontext.Value(raw), []byte(raw), fields} {
		got, ok := EncodeJSON(v)
		assert.True(t, ok)
		assert.Equal(t, sorted, got)
	}
	for _, v := range []any{[]byte("{"), math.NaN()} {
		_, ok := EncodeJSON(v)
		assert.False(t, ok)
	}
	b, ok := DecodeJSON[[]byte](raw)
	assert.True(t, ok)
	assert.Equal(t, []byte(raw), b)
	value, ok := DecodeJSON[any](raw)
	assert.True(t, ok)
	assert.Equal(t, jsontext.Value(raw), value)
	decoded, ok := DecodeJSON[map[string]int64](raw)
	assert.True(t, ok)
	assert.Equal(t, fields, decoded)
	_, ok = DecodeJSON[int](raw)
	assert.False(t, ok)
}

func TestExactNumbers(t *testing.T) {
	for _, n := range []int64{math.MinInt64, -1, 0, 1 << 53, 1<<53 + 2, math.MaxInt64 - 1023} {
		assert.True(t, ExactReal(n))
		assert.True(t, ExactInteger(float64(n)))
	}
	for _, n := range []int64{math.MinInt64 + 1, 1<<53 + 1, math.MaxInt64} {
		assert.False(t, ExactReal(n))
	}
	for _, n := range []float64{0.5, 1 << 63, math.Nextafter(-1<<63, math.Inf(-1)), math.Inf(1), math.NaN()} {
		assert.False(t, ExactInteger(n))
	}
}
