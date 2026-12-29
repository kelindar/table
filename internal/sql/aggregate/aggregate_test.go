package aggregate

import (
	"math"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccumulator(t *testing.T) {
	a := aggregate{resultSpec: resultSpec{reducer: reducers.Lookup("sum"), kind: kindInteger}, distinct: true}
	var s accumulator
	meter := &limit.Meter{Options: limit.Options{MaxBufferedBytes: 96}}
	assert.Nil(t, s.result(a.resultSpec))
	for _, v := range []any{nil, int64(2), int64(2), int64(-1)} {
		require.NoError(t, s.add(&a, input{Value: record.ScalarValue(v)}, meter))
	}
	assert.Equal(t, int64(96), meter.Memory, "only unique non-NULL inputs consume space")
	assert.Equal(t, int64(1), s.result(a.resultSpec))
	assert.ErrorContains(t, s.add(&a, input{Value: record.ScalarValue(int64(math.MaxInt64))}, nil), "overflow")
}

func TestStatistics(t *testing.T) {
	for _, op := range []string{"sum", "avg", "total", "variance", "weighted_avg"} {
		t.Run(op, func(t *testing.T) {
			x := record.ScalarValue(math.MaxFloat64)
			a := aggregate{resultSpec: resultSpec{reducer: reducers.Lookup(op), kind: kindNumber}}
			var s accumulator
			if op == "weighted_avg" {
				require.NoError(t, s.pair(&a, x, record.Value{}))
				assert.ErrorContains(t, s.pair(&a, x, x), "non-finite")
				return
			}
			if op == "total" {
				x.Real = -x.Real
			}
			require.NoError(t, s.add(&a, input{Value: x}, nil))
			if op == "variance" {
				x.Real = -x.Real
			}
			assert.EqualError(t, s.add(&a, input{Value: x}, nil), "non-finite "+op)
		})
	}
}

func TestNumericInput(t *testing.T) {
	var n, calls, reals int64
	p := Plan{
		inputs: []inputSlot{{Expression: record.Expression{Name: "n", Integer: func(*table.RowReader) (int64, bool) {
			calls++
			return n, n != 0
		}}}, {Expression: record.Expression{Name: "price", Number: func(*table.RowReader) (float64, bool) {
			reals++
			return 1.5, n <= 0
		}}}},
		aggregates: []aggregate{
			{resultSpec: resultSpec{reducer: reducers.Lookup("sum"), kind: kindInteger}},
			{resultSpec: resultSpec{reducer: reducers.Lookup("count"), kind: kindInteger}},
			{resultSpec: resultSpec{reducer: reducers.Lookup("count"), kind: kindInteger}, input: -1},
			{resultSpec: resultSpec{reducer: reducers.Lookup("count"), kind: kindInteger}, input: 1},
		},
		states: make([]accumulator, 4),
	}
	p.bindInputs()
	require.NoError(t, p.Init(nil))
	for _, n = range []int64{0, -5, 8} {
		require.NoError(t, p.Add(nil))
	}
	require.Equal(t, int64(3), calls)
	require.Equal(t, int64(3), reals)
	require.Equal(t, int64(3), p.states[2].count)
	require.Equal(t, int64(2), p.states[3].count)
	require.Equal(t, int64(3), p.states[0].Int)
	require.Equal(t, int64(2), p.states[1].count)
	n = math.MaxInt64
	require.ErrorContains(t, p.Add(nil), "overflow")
}
