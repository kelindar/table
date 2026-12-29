package schema

import (
	"encoding/json/jsontext"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/kelindar/table/internal/simd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConversion(t *testing.T) {
	_, ok := (Cell{Type: Real, Number: math.NaN()}).As[jsontext.Value](0)
	assert.False(t, ok)
	_, ok = (Cell{Type: Text, Text: "true"}).As[bool](0)
	assert.False(t, ok)
	_, ok = numberAs[complex64](1)
	assert.False(t, ok)
}

func TestRealLimits(t *testing.T) {
	for _, tc := range []struct {
		value            float64
		signed, unsigned bool
	}{
		{math.NaN(), false, false}, {math.Inf(1), false, false},
		{-0x1p63, true, false}, {-0.5, false, false}, {0, true, true},
		{0.5, false, false}, {1 << 32, true, true},
		{0x1p63, false, true}, {math.Nextafter(0x1p64, 0), false, true}, {0x1p64, false, false},
	} {
		t.Run(strconv.FormatFloat(tc.value, 'g', -1, 64), func(t *testing.T) {
			n, ok := numberAs[int64](tc.value)
			assert.Equal(t, tc.signed, ok)
			if ok {
				assert.Equal(t, tc.value, float64(n))
			}
			native, ok := numberAs[uint](tc.value)
			assert.Equal(t, tc.unsigned && tc.value < 1<<strconv.IntSize, ok)
			if ok {
				assert.Equal(t, tc.value, float64(native))
			}
			u, ok := numberAs[uint64](tc.value)
			assert.Equal(t, tc.unsigned, ok)
			if ok {
				assert.Equal(t, tc.value, float64(u))
			}
		})
	}
}

func TestNativeValues(t *testing.T) {
	text, ok := (Definition{Kind: Text}).TextCell("abc")
	require.True(t, ok)
	assert.Equal(t, "abc", Definition{}.Resolve(text).Value())
	assert.Equal(t, true, (Cell{Type: Boolean, Integer: 1}).Value())
	assert.Equal(t, int64(42), (Cell{Type: Integer, Integer: 42}).Value())
	date, ok := DateCell(time.Unix(0, 42))
	require.True(t, ok)
	assert.Equal(t, time.Unix(0, 42).UTC(), date.Value())
	nanos, ok := date.As[int64](0)
	assert.True(t, ok)
	assert.Equal(t, int64(42), nanos)
	number := Cell{Type: Real, Number: 42}
	assert.Equal(t, 42.0, number.Value())
	n, ok := number.As[uint](0)
	assert.True(t, ok)
	assert.Equal(t, uint(42), n)
	x, ok := number.As[float32](0)
	assert.True(t, ok)
	assert.Equal(t, float32(42), x)
	raw, ok := (Cell{Type: JSON, Text: "[1]"}).As[jsontext.Value](0)
	assert.True(t, ok)
	assert.JSONEq(t, "[1]", string(raw))
}

func TestPackedValues(t *testing.T) {
	blob := Cell{Type: Blob, Text: "abc"}
	assert.Equal(t, []byte("abc"), blob.Value())
	raw, ok := blob.As[jsontext.Value](0)
	require.True(t, ok)
	assert.Equal(t, "\"YWJj\"", string(raw))
	_, ok = blob.As[string](0)
	assert.False(t, ok)
	for _, decl := range []string{"VECTOR8(2)", "VECTOR16(2)", "VECTOR4(2)"} {
		_, d := parseType(decl)
		v := []float32{1, -1}
		packed, ok := d.Kind.VectorWidth().Encode(v, d.Dims)
		require.True(t, ok)
		c := Cell{Type: d.Kind, Text: packed}
		decoded, ok := c.As[[]float32](d.Dims)
		require.True(t, ok)
		assert.InDeltaSlice(t, v, decoded, 0.15)
		p, ok := c.As[simd.Packed](d.Dims)
		require.True(t, ok)
		assert.Equal(t, packed, string(p.Data))
	}
}
