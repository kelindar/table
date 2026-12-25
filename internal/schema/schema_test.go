package schema

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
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
