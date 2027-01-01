package schema

import (
	"encoding/json/jsontext"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	textDecl = "TEXT"
	realDecl = "REAL"
	boolDecl = "BOOLEAN"
	dateDecl = "DATETIME"
)

func TestCellFrom(t *testing.T) {
	instant := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		decl, raw string
		input     any
	}{
		{textDecl, `"abc"`, "abc"},
		{"TEXT IN ('a','b')", `"b"`, "b"},
		{boolDecl, "true", true},
		{boolDecl, "false", false},
		{"INTEGER", "-9223372036854775808", int64(math.MinInt64)},
		{realDecl, "0.5", 0.5},
		{dateDecl, `"2020-01-01T00:00:00Z"`, instant},
		{"BLOB", `"YWJj"`, []byte("abc")},
		{"JSON", `{"z":1,"a":2}`, map[string]int{"a": 2, "z": 1}},
		{"VECTOR16(1)", `"ADw="`, []float32{1}},
		{"VECTOR32(1)", `"AACAPw=="`, []float32{1}},
	} {
		t.Run(tc.decl, func(t *testing.T) {
			_, d := parseColumn("x", tc.decl)
			c, ok := CellFrom(tc.input, d)
			require.True(t, ok)
			assert.True(t, ValidValue(d, c, 128))
			data := jsontext.Value(tc.raw)
			raw, ok := CellFrom(data, d)
			clear(data)
			require.True(t, ok)
			assert.Equal(t, c, raw)
			parsed, ok := CellFromGJSON(gjson.Parse(tc.raw), d)
			require.True(t, ok)
			assert.Equal(t, c, parsed)
		})
	}
}

func TestInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		kind  Type
		input any
	}{
		{Text, 1}, {Text, jsontext.Value("null")}, {Text, jsontext.Value("1")}, {DateTime, 1}, {DateTime, jsontext.Value(`"bad"`)},
		{Integer, jsontext.Value("1.5")}, {Integer, jsontext.Value("true")}, {Real, jsontext.Value("false")}, {Boolean, "false"}, {Vector4, "abc"},
	} {
		_, ok := CellFrom(tc.input, Definition{Kind: tc.kind})
		assert.False(t, ok)
	}
	_, ok := CellFromGJSON(gjson.Parse(`"bad"`), Definition{Kind: DateTime})
	assert.False(t, ok)
}

func TestRealInput(t *testing.T) {
	d := Definition{Kind: Real}
	for _, v := range []any{int(1), int8(1), int16(1), int32(1), int64(1), uint(1), uint8(1), uint16(1), uint32(1), uint64(1), float32(1), float64(1)} {
		c, ok := CellFrom(v, d)
		require.True(t, ok)
		assert.Equal(t, 1.0, c.Number)
	}
	for _, v := range []any{"1", math.Inf(1), math.NaN(), int64(1<<53 + 1), uint64(1<<53 + 1), int64(math.MaxInt64), uint64(math.MaxUint64)} {
		_, ok := CellFrom(v, d)
		assert.False(t, ok)
	}
}

func TestReadValue(t *testing.T) {
	_, d := parseColumn("x", "TEXT IN ('a','b')")
	c, ok := ReadValue(d, gjson.Parse("1"), nil)
	require.True(t, ok)
	assert.Equal(t, "b", c)
	_, ok = ReadValue(d, gjson.Parse("2"), nil)
	assert.False(t, ok)
	c, ok = ReadValue(Definition{Kind: Text}, gjson.Parse(`"plain"`), nil)
	require.True(t, ok)
	assert.Equal(t, "plain", c)
	c, ok = ReadValue(Definition{Kind: JSON}, gjson.Parse("[1]"), nil)
	require.True(t, ok)
	assert.Equal(t, jsontext.Value("[1]"), c)
	data := []byte{0, 2, 1, 2}
	blob := Definition{Kind: Blob}
	c, ok = ReadValue(blob, gjson.Parse("1"), data)
	require.True(t, ok)
	clear(data)
	assert.Equal(t, []byte{1, 2}, c)
	_, _, ok = BorrowCell(gjson.Parse("4"), blob, data)
	assert.False(t, ok)
}

func TestInvalidValue(t *testing.T) {
	assert.False(t, ValidValue(Definition{}, Cell{}, 4))
	for _, tc := range []struct {
		decl string
		c    Cell
	}{
		{boolDecl, Cell{Type: Boolean, Integer: 2}},
		{"INTEGER", Cell{Type: Integer, Number: 1}},
		{"INTEGER > 1", Cell{Type: Integer, Integer: 0}},
		{realDecl, Cell{Type: Real, Integer: 1}},
		{realDecl, Cell{Type: Real, Number: math.NaN()}},
		{textDecl, Cell{Type: Text, Text: "\xff"}},
		{"BLOB", Cell{Type: Blob, Text: "12345678"}},
		{"JSON", Cell{Type: JSON, Text: "[ 1 ]"}},
		{"VECTOR16(1)", Cell{Type: Vector16, Text: "123"}},
		{"TEXT IN ('a')", Cell{Type: Dictionary, Number: 2}},
	} {
		_, d := parseColumn("x", tc.decl)
		require.NotZero(t, d.Kind)
		assert.False(t, ValidValue(d, tc.c, 7), tc.decl)
	}
}
