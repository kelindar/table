package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestComparison(t *testing.T) {
	output := "goos: linux\nBenchmarkExperiment/20 20 101.5 ns/op 560 B/op\nPASS\n"
	assert.Equal(t, map[string]float64{"Experiment/20": 101.5}, timings(output))
	assert.Panics(t, func() { timings("PASS") })
	assert.Panics(t, func() { timings(output + output) })
	for _, tc := range []struct {
		name    string
		samples []float64
		change  float64
		slow    int
	}{
		{"noise", []float64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 8}, 0, 1},
		{"boundary", []float64{1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1, 1.1}, 10, 0},
		{"persistent", []float64{1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1.2, 1}, 20, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			change, slow := comparison(tc.samples)
			assert.InDelta(t, tc.change, change, 0.001)
			assert.Equal(t, tc.slow, slow)
		})
	}
}
