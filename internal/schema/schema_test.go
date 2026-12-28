package schema

import (
	"math"
	"strconv"
	"testing"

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

func TestDictionary(t *testing.T) {
	_, defs, err := Compile(map[string]string{"s": "TEXT IN ('b','a')"})
	require.NoError(t, err)
	d := defs["s"]
	value, ok := d.TextCell("a")
	require.True(t, ok)
	assert.Equal(t, float64(1), value.Number)
	assert.True(t, d.ValidIndex(value.Number))
	assert.False(t, d.ValidIndex(1.5))
	assert.Equal(t, "a", d.Resolve(value).Text)
	_, ok = d.TextCell("c")
	assert.False(t, ok)
}

func TestInvalidSchema(t *testing.T) {
	for _, decl := range []string{"ENUM('b','a')", "NUMBER", "DATE"} {
		_, _, err := Compile(map[string]string{"s": decl})
		require.ErrorIs(t, err, ErrInvalid)
	}
	_, _, err := Compile(nil)
	require.ErrorIs(t, err, ErrInvalid)
	assert.Positive(t, RowSizeLimit(map[string]string{"x": "TEXT"}, 32))
}
