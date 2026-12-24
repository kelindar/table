package aggregate

import (
	"math"
	"testing"

	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccumulator(t *testing.T) {
	a := aggregate{reducer: reducers.Lookup("sum"), kind: "integer", distinct: true}
	var s accumulator
	assert.Nil(t, s.result(a))
	for _, v := range []any{nil, int64(2), int64(2), int64(-1)} {
		require.NoError(t, s.add(a, record.ScalarValue(v)))
	}
	assert.Equal(t, int64(1), s.result(a))
	assert.ErrorContains(t, s.add(a, record.ScalarValue(int64(math.MaxInt64))), "overflow")
}
