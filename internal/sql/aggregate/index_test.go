package aggregate

import (
	"math"
	"testing"

	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
)

func TestGroupIndex(t *testing.T) {
	var m groupIndex
	for i, key := range [][]record.Value{
		{record.ScalarValue("ab"), record.ScalarValue("c")},
		{record.ScalarValue("a"), record.ScalarValue("bc")},
		{record.ScalarValue("a"), record.ScalarValue("")},
		{record.ScalarValue("a"), {}},
	} {
		index, fresh := m.find(key, nil)
		assert.True(t, fresh)
		assert.Equal(t, i, index)
		index, fresh = m.find(key, nil)
		assert.False(t, fresh)
		assert.Equal(t, i, index)
	}
}

func TestNumericKeys(t *testing.T) {
	var m groupIndex
	for i, x := range []any{0.0, nil, 1.5, math.Copysign(0, -1), nil, 1.5} {
		index, fresh := m.number(record.ScalarValue(x))
		assert.Equal(t, i%3, index)
		assert.Equal(t, i < 3, fresh)
	}
}
