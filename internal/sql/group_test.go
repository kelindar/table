package sql

import (
	"testing"

	"github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupPlan(t *testing.T) {
	for q, want := range map[string]bool{
		"SELECT COUNT(*) FROM items":                   false,
		"SELECT DISTINCT price FROM items":             false,
		"SELECT SUM(price) FROM items":                 true,
		"SELECT coalesce(MAX(price),0) FROM items":     true,
		"SELECT price FROM items GROUP BY price":       true,
		"SELECT COUNT(*) FROM items HAVING COUNT(*)>0": true,
	} {
		s, err := Parse(q)
		require.NoError(t, err)
		assert.Equal(t, want, s.grouped, q)
	}
}

func TestGroupAllocations(t *testing.T) {
	var score float64
	p := groupPlan{
		keys:       []expression{{kind: "integer", integer: func(*table.RowReader) (int64, bool) { return int64(score) % 10, true }}},
		inputs:     []expression{{kind: "number", number: func(*table.RowReader) (float64, bool) { return score, true }}},
		aggregates: []aggregate{{op: "count", kind: "integer", input: -1}, {op: "sum", kind: "number", input: 0}, {op: "max", kind: "number", input: 0}},
		scratch:    make([]value, 2),
	}
	for i := range 10 {
		score = float64(i)
		require.NoError(t, p.add(nil))
	}
	var err error
	allocs := testing.AllocsPerRun(100, func() {
		for range 1000 {
			score++
			if err = p.add(nil); err != nil {
				return
			}
		}
	})
	require.NoError(t, err)
	assert.Equal(t, 10, p.rows)
	assert.Zero(t, allocs)
}
