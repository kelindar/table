package aggregate

import (
	"math"
	"testing"

	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccumulator(t *testing.T) {
	a := aggregate{reducer: reducers.Lookup("sum"), kind: "integer", distinct: true}
	var s accumulator
	meter := &limit.Meter{Options: limit.Options{MaxBufferedBytes: 96}}
	assert.Nil(t, s.result(a))
	for _, v := range []any{nil, int64(2), int64(2), int64(-1)} {
		require.NoError(t, s.add(&a, input{Value: record.ScalarValue(v)}, meter))
	}
	assert.Equal(t, int64(96), meter.Memory, "only unique non-NULL inputs consume space")
	assert.Equal(t, int64(1), s.result(a))
	assert.ErrorContains(t, s.add(&a, input{Value: record.ScalarValue(int64(math.MaxInt64))}, nil), "overflow")
}

func TestStatistics(t *testing.T) {
	for _, op := range []string{"sum", "variance", "weighted_avg"} {
		t.Run(op, func(t *testing.T) {
			x := record.ScalarValue(math.MaxFloat64)
			a := aggregate{reducer: reducers.Lookup(op), kind: kindNumber}
			var s accumulator
			if op == "weighted_avg" {
				require.NoError(t, s.pair(&a, x, record.Value{}))
				assert.ErrorContains(t, s.pair(&a, x, x), "non-finite")
				return
			}
			require.NoError(t, s.add(&a, input{Value: x}, nil))
			if op == "variance" {
				x.Real = -x.Real
			}
			assert.ErrorContains(t, s.add(&a, input{Value: x}, nil), "non-finite")
		})
	}
}
