package sql

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccumulator(t *testing.T) {
	a := aggregate{op: "sum", kind: "integer", distinct: true}
	var s accumulator
	assert.Nil(t, s.result(a))
	for _, v := range []any{nil, int64(2), int64(2), int64(-1)} {
		require.NoError(t, s.add(a, scalarValue(v)))
	}
	assert.Equal(t, int64(1), s.result(a))
	assert.ErrorContains(t, s.add(a, scalarValue(int64(math.MaxInt64))), "overflow")
}

func TestGroupIndex(t *testing.T) {
	var m groupIndex
	for i, key := range [][]value{
		{scalarValue("ab"), scalarValue("c")},
		{scalarValue("a"), scalarValue("bc")},
		{scalarValue("a"), scalarValue("")},
		{scalarValue("a"), {}},
	} {
		index, fresh := m.find(key)
		assert.True(t, fresh)
		assert.Equal(t, i, index)
		index, fresh = m.find(key)
		assert.False(t, fresh)
		assert.Equal(t, i, index)
	}
}
