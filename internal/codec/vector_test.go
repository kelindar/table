package codec

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/kelindar/table/internal/simd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPackedDistance(t *testing.T) {
	for _, width := range []Vector{8, 16, 32} {
		for _, n := range []int{1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65, 768, 1537} {
			name := fmt.Sprintf("VECTOR%d(%d)", width, n)
			a, v := make([]float32, n), make([]float32, n)
			for i := range a {
				a[i] = float32(math.Cos(float64(i)))
				v[i] = float32(math.Sin(float64(i) + 0.37))
			}
			q, ok := simd.NewCosine(a)
			require.True(t, ok)
			c, ok := width.Encode(v, n)
			require.True(t, ok)
			raw := append([]byte{0}, c...)[1:]
			width.Packed(raw).Unpack(v)
			want, ok := q.Distance(v)
			require.True(t, ok)
			got, ok := q.DistancePacked(width.Packed(raw))
			require.True(t, ok, name)
			assert.InDelta(t, want, got, 1e-13, name)
		}
	}
}

func BenchmarkPackedDistance(b *testing.B) {
	for _, width := range []Vector{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name := fmt.Sprintf("VECTOR%d(%d)", width, n)
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			q, ok := simd.NewCosine(v)
			require.True(b, ok)
			c, ok := width.Encode(v, n)
			require.True(b, ok)
			raw := append([]byte{0}, c...)[1:]
			b.Run(name+"/unpack", func(b *testing.B) {
				for b.Loop() {
					width.Packed(raw).Unpack(v)
					q.Distance(v)
				}
			})
			b.Run(name+"/packed", func(b *testing.B) {
				for b.Loop() {
					q.DistancePacked(width.Packed(raw))
				}
			})
		}
	}
}

func TestEncodeVector(t *testing.T) {
	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			width Vector
			input any
			dims  int
		}{
			{8, "x", 1},
			{8, []float32{}, 0},
			{16, []float32{1}, 2},
			{32, []float32{float32(math.Inf(1))}, 1},
			{64, []float32{1}, 1},
		} {
			c, ok := tc.width.Encode(tc.input, tc.dims)
			assert.False(t, ok)
			assert.Empty(t, c)
		}
	})
	t.Run("ownership", func(t *testing.T) {
		for _, width := range []Vector{8, 16, 32} {
			const n = 3
			v := []float32{-1, 0, 1}
			c, ok := width.Encode(v, n)
			require.True(t, ok)
			assert.Equal(t, []float32{-1, 0, 1}, v)
			clear(v)
			assert.Equal(t, []float32{-1, 0, 1}, width.Decode(c))
		}
	})
}

func BenchmarkEncodeVector(b *testing.B) {
	for _, width := range []Vector{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name := fmt.Sprintf("VECTOR%d(%d)", width, n)
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					width.Encode(v, n)
				}
			})
		}
	}
}

func TestValidBinary(t *testing.T) {
	const w = Vector(8)
	raw := make([]byte, w.Size(65))
	for _, scale := range []float32{0, -1, math.MaxFloat32, float32(math.NaN()), float32(math.Inf(1))} {
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		assert.False(t, w.Valid(string(raw), 65))
	}
	binary.LittleEndian.PutUint32(raw, math.Float32bits(math.SmallestNonzeroFloat32))
	assert.True(t, w.Valid(string(raw), 65))
	for i := 4; i < len(raw); i++ {
		raw[i] = 0x80
		require.False(t, w.Valid(string(raw), 65))
		raw[i] = 0x81
	}
	assert.True(t, w.Valid(string(raw), 65))
	for _, width := range []Vector{8, 16, 32} {
		const n = 768
		c, ok := width.Encode(make([]float32, n), n)
		require.True(t, ok)
		assert.True(t, width.Valid(c, n))
		assert.False(t, width.Valid(c[1:], n))
		assert.False(t, width.Valid(c+"x", n))
	}
}

func BenchmarkValidBinary(b *testing.B) {
	for _, width := range []Vector{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name := fmt.Sprintf("VECTOR%d(%d)", width, n)
			c, ok := width.Encode(make([]float32, n), n)
			require.True(b, ok)
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					width.Valid(c, n)
				}
			})
		}
	}
}
