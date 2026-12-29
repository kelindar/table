//go:build !race

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The race detector randomly drops pooled objects. Measure in a separate,
// uninstrumented CI step, with room for fixed database/sql setup costs.
func TestReadBudgets(t *testing.T) {
	limits := map[string]float64{
		"read/directory":   0,
		"sql/text-sort":    16,
		"sql/pinned":       16,
		"sql/results":      12,
		"sql/native":       12,
		"sql/multi-blob":   12,
		"sql/filter-share": 18,
		"sql/trials":       16,
		"sql/raw":          16,
		"sql/blob":         1016, // one owned copy per row
		"sql/filter-avg":   20,
		"sql/arm-bucket":   20,
	}
	withFixture(func(f *fixture) {
		cases(f, func(name string, op func(int), _ ...int) {
			limit, ok := limits[name]
			if !ok {
				return
			}
			delete(limits, name)
			t.Run(name, func(t *testing.T) {
				// An unrelated background allocation can affect a single batch.
				run := func() { op(1) }
				run()
				best := testing.AllocsPerRun(10, run)
				for range 2 {
					best = min(best, testing.AllocsPerRun(10, run))
				}
				assert.LessOrEqual(t, best, limit)
			})
		})
	})
	assert.Empty(t, limits, "missing quick benchmarks")
}
