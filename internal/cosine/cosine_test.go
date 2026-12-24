package cosine

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDot(t *testing.T) {
	rng := rand.New(rand.NewPCG(17, 9))
	a, b := make([]float32, 1537), make([]float32, 1537)
	for i := range a {
		a[i] = rng.Float32()*2 - 1
		b[i] = rng.Float32()*2 - 1
	}
	for _, n := range []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 128, 511, 1536, 1537} {
		assert.InDelta(t, scalar(a[:n], b[:n]), dot(a[:n], b[:n]), 1e-11, n)
	}
}

func TestDistance(t *testing.T) {
	for _, scale := range []float32{1, math.SmallestNonzeroFloat32, math.MaxFloat32} {
		v := []float32{scale, 0}
		q, ok := New(v)
		require.True(t, ok)
		v[0] = 0
		for i, w := range [][]float32{{scale, 0}, {0, scale}, {-scale, 0}} {
			d, ok := q.Distance(w)
			assert.True(t, ok)
			assert.InDelta(t, float64(i), d, 1e-14)
		}
	}
	q, ok := New([]float32{1, 1})
	require.True(t, ok)
	for _, bad := range [][]float32{nil, {0, 0}, {float32(math.NaN()), 1}, {1, float32(math.Inf(1))}} {
		_, ok := New(bad)
		assert.False(t, ok)
		_, ok = q.Distance(bad)
		assert.False(t, ok)
	}
}
