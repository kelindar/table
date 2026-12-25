package simd

import (
	"fmt"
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
		want := scalar(a[:n], b[:n])
		assert.InDelta(t, want, dot(a[:n], b[:n]), 1e-11, n)
		norm2, product := fused(a[:n], b[:n])
		wantNorm, wantProduct := fusedScalar(a[:n], b[:n])
		assert.InDelta(t, wantNorm, norm2, 1e-11, n)
		assert.InDelta(t, wantProduct, product, 1e-11, n)
		assert.InDelta(t, scalar(b[:n], b[:n]), norm2, 1e-11, n)
		assert.InDelta(t, want, product, 1e-11, n)
	}
}

func TestDistance(t *testing.T) {
	for _, scale := range []float32{1, math.SmallestNonzeroFloat32, math.MaxFloat32} {
		v := []float32{scale, 0}
		q, ok := NewCosine(v)
		require.True(t, ok)
		v[0] = 0
		for i, w := range [][]float32{{scale, 0}, {0, scale}, {-scale, 0}} {
			d, ok := q.Distance(w)
			assert.True(t, ok)
			assert.InDelta(t, float64(i), d, 1e-14)
		}
	}
	q, ok := NewCosine([]float32{1, 1})
	require.True(t, ok)
	for _, bad := range [][]float32{nil, {0, 0}, {float32(math.NaN()), 1}, {1, float32(math.Inf(1))}} {
		_, ok := NewCosine(bad)
		assert.False(t, ok)
		_, ok = q.Distance(bad)
		assert.False(t, ok)
	}
}

func TestFusedDistance(t *testing.T) {
	v := make([]float32, 65)
	for _, scale := range []float32{math.SmallestNonzeroFloat32, math.MaxFloat32} {
		for i := range v {
			v[i] = scale
		}
		q, ok := NewCosine(v)
		require.True(t, ok)
		for _, i := range []int{0, 32, 64} {
			v[i] = -scale
			d, ok := q.Distance(v)
			assert.True(t, ok)
			assert.InDelta(t, 2.0/65, d, 1e-14)
			for _, invalid := range []float32{float32(math.NaN()), float32(math.Inf(-1))} {
				v[i] = invalid
				_, ok = q.Distance(v)
				assert.False(t, ok)
			}
			v[i] = scale
		}
	}
}

func BenchmarkDistance(b *testing.B) {
	rng := rand.New(rand.NewPCG(17, 9))
	for _, n := range []int{64, 768, 1536} {
		a, v := make([]float32, n), make([]float32, n)
		for i := range a {
			a[i], v[i] = rng.Float32()*2-1, rng.Float32()*2-1
		}
		q, ok := NewCosine(a)
		require.True(b, ok)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for b.Loop() {
				q.Distance(v)
			}
		})
	}
}

func TestMetrics(t *testing.T) {
	a, b := []float32{3, 4}, []float32{0, 4}
	assert.Equal(t, 5.0, Norm(a))
	assert.Equal(t, 16.0, Dot(a, b))
	assert.Equal(t, 3.0, L2(a, b))
	assert.Equal(t, 1.0, L2([]float32{1e20, 1}, []float32{1e20, 2}))
}
