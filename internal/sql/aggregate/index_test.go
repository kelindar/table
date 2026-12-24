package aggregate

import (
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
		index, fresh := m.find(key)
		assert.True(t, fresh)
		assert.Equal(t, i, index)
		index, fresh = m.find(key)
		assert.False(t, fresh)
		assert.Equal(t, i, index)
	}
}
