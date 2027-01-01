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
	for _, width := range []Vector{4, 8, 16, 32} {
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
			v = width.Packed(raw, n).Decode(v)
			want, ok := q.Distance(v)
			require.True(t, ok)
			got, ok := q.DistancePacked(width.Packed(raw, n))
			require.True(t, ok, name)
			assert.InDelta(t, want, got, 1e-6, name)
		}
	}
}

func BenchmarkPackedDistance(b *testing.B) {
	for _, width := range []Vector{4, 8, 16, 32} {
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
					v = width.Packed(raw, n).Decode(v)
					q.Distance(v)
				}
			})
			b.Run(name+"/packed", func(b *testing.B) {
				for b.Loop() {
					q.DistancePacked(width.Packed(raw, n))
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
			{4, []float32{float32(math.Inf(1))}, 1},
			{64, []float32{1}, 1},
		} {
			c, ok := tc.width.Encode(tc.input, tc.dims)
			assert.False(t, ok)
			assert.Empty(t, c)
		}
	})
	t.Run("binary32", func(t *testing.T) {
		input := []float32{math.Nextafter32(1, 2), math.Float32frombits(1 << 31), math.SmallestNonzeroFloat32}
		raw, ok := Vector(32).Encode(input, len(input))
		require.True(t, ok)
		assert.Equal(t, []byte{1, 0, 128, 63, 0, 0, 0, 128, 1, 0, 0, 0}, []byte(raw))
		got := Vector(32).Packed([]byte(raw), len(input)).Decode(nil)
		for i, x := range input {
			assert.Equal(t, math.Float32bits(x), math.Float32bits(got[i]))
		}
	})
	t.Run("ownership", func(t *testing.T) {
		for _, width := range []Vector{4, 8, 16, 32} {
			const n = 3
			v := []float32{-1, 0, 1}
			c, ok := width.Encode(v, n)
			require.True(t, ok)
			assert.Equal(t, []float32{-1, 0, 1}, v)
			clear(v)
			assert.InDeltaSlice(t, []float32{-1, 0, 1}, width.Packed([]byte(c), n).Decode(nil), 0.13)
		}
	})
}

func BenchmarkEncodeVector(b *testing.B) {
	for _, width := range []Vector{4, 8, 16, 32} {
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
	for _, w := range []Vector{4, 8, 16, 32} {
		raw, ok := w.Encode(make([]float32, 33), 33)
		require.True(t, ok)
		b := []byte(raw)
		if w == 32 {
			binary.LittleEndian.PutUint32(b[w.Size(32):], 0x7f800000)
		} else {
			binary.LittleEndian.PutUint16(b[w.Size(32):], 0x7c00)
		}
		assert.False(t, w.Valid(string(b), 33))
		if w < 16 {
			b = []byte(raw)
			b[len(b)-1] ^= 1
			assert.False(t, w.Valid(string(b), 33))
		}
	}
	for _, width := range []Vector{4, 8, 16, 32} {
		const n = 768
		c, ok := width.Encode(make([]float32, n), n)
		require.True(t, ok)
		assert.True(t, width.Valid(c, n))
		assert.False(t, width.Valid(c[1:], n))
		assert.False(t, width.Valid(c+"x", n))
	}
}

func BenchmarkValidBinary(b *testing.B) {
	for _, width := range []Vector{4, 8, 16, 32} {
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
