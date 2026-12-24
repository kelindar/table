package aggregate

import (
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupAllocations(t *testing.T) {
	var score float64
	p := Plan{
		keys:       []record.Expression{{Kind: "integer", Integer: func(*table.RowReader) (int64, bool) { return int64(score) % 10, true }}},
		inputs:     []record.Expression{{Kind: "number", Number: func(*table.RowReader) (float64, bool) { return score, true }}},
		aggregates: []aggregate{{reducer: reducers.Lookup("count"), kind: "integer", input: -1}, {reducer: reducers.Lookup("sum"), kind: "number", input: 0}, {reducer: reducers.Lookup("max"), kind: "number", input: 0}},
		scratch:    make([]record.Value, 2),
	}
	for i := range 10 {
		score = float64(i)
		require.NoError(t, p.Add(nil))
	}
	var err error
	allocs := testing.AllocsPerRun(100, func() {
		for range 1000 {
			score++
			if err = p.Add(nil); err != nil {
				return
			}
		}
	})
	require.NoError(t, err)
	assert.Equal(t, 10, p.Rows)
	assert.Zero(t, allocs)
}
