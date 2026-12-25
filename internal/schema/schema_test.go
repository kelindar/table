package schema

import (
	"math"
	"strconv"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRowSizeLimit(t *testing.T) {
	schema := map[string]string{"a": "TEXT", "b": "TEXT"}
	assert.Zero(t, RowSizeLimit(schema, 0))
	assert.Zero(t, RowSizeLimit(schema, -1))
	if strconv.IntSize == 64 {
		for _, size := range []int{math.MaxInt, math.MaxInt / 6, math.MaxInt / 10} {
			assert.Equal(t, int64(math.MaxInt64), RowSizeLimit(schema, size))
		}
	}
}

func TestStoredColumns(t *testing.T) {
	stored := map[string]string{"s": "ENUM('b','a')", "v": "VECTOR(2)", "n": "NUMBER", "d": "DATE"}
	data, err := codec.Pack(ObjectTag, stored)
	require.NoError(t, err)
	canonical, defs, err := Decode(data)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"s": "TEXT CHECK (s IN ('b','a'))", "v": "VECTOR32(2)", "n": "REAL", "d": "DATETIME"}, canonical)
	assert.Equal(t, Hash(map[string]string{"d": "DATETIME", "n": "REAL", "s": stored["s"], "v": stored["v"]}, nil), Hash(canonical, defs))
	d := defs["s"]
	value, ok := d.TextCell("a")
	require.True(t, ok)
	assert.Equal(t, float64(1), value.Number)
	assert.True(t, d.ValidIndex(value.Number))
	assert.False(t, d.ValidIndex(1.5))
	assert.Equal(t, "a", d.Resolve(value).Text)
	_, ok = d.TextCell("c")
	assert.False(t, ok)
	// Compile stops at the first invalid column. Check every stored alias.
	for id, decl := range stored {
		_, _, err := Compile(map[string]string{id: decl})
		assert.ErrorIs(t, err, ErrInvalid, decl)
	}
}

func TestDecode(t *testing.T) {
	for _, kind := range []Type{Text, Real, DateTime, Dictionary} {
		data, err := codec.Pack(legacyTag, map[string]Type{"x": kind})
		require.NoError(t, err)
		_, defs, err := Decode(data)
		if kind == Dictionary {
			assert.ErrorIs(t, err, ErrInvalid)
		} else {
			require.NoError(t, err)
			assert.Equal(t, kind, defs["x"].Kind)
		}
		_, _, err = Decode(data[:len(data)-1])
		assert.Error(t, err)
	}
	_, _, err := Decode(nil)
	assert.Error(t, err)
	_, _, err = Compile(nil)
	assert.ErrorIs(t, err, ErrInvalid)
	assert.Positive(t, RowSizeLimit(map[string]string{"x": "TEXT"}, 32))
}
