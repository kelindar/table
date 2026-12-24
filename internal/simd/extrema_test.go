package simd

import (
	"github.com/stretchr/testify/assert"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestExtrema(t *testing.T) {
	r := rand.New(rand.NewPCG(22, 11))
	x := make([]float64, 258)
	for i := range x {
		x[i] = r.Float64() - 0.5
	}
	for i := 1; i < len(x); i++ {
		v := x[1 : i+1]
		low, high := Extrema(v)
		assert.Equal(t, slices.Min(v), low)
		assert.Equal(t, slices.Max(v), high)
	}
}

func BenchmarkExtrema(b *testing.B) {
	var block [128]float64
	for i := range block {
		block[i] = float64(i)
	}
	b.Run("native", func(b *testing.B) {
		for b.Loop() {
			Extrema(block[:])
		}
	})
	b.Run("scalar", func(b *testing.B) {
		for b.Loop() {
			_, _ = slices.Min(block[:]), slices.Max(block[:])
		}
	})
}
