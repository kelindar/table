package simd

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPacked(t *testing.T) {
	q, ok := NewCosine([]float32{1, 0})
	require.True(t, ok)
	for _, v := range []Packed{
		{}, {make([]byte, 2), 4}, {make([]byte, 5), 8}, {make([]byte, 7), 8},
		{make([]byte, 3), 16}, {make([]byte, 5), 16}, {make([]byte, 7), 32}, {make([]byte, 9), 32},
		{make([]byte, 6), 8}, {make([]byte, 4), 16}, {make([]byte, 8), 32},
	} {
		_, ok := q.DistancePacked(v)
		assert.False(t, ok, v)
	}
}

func TestPackedScale(t *testing.T) {
	q, ok := NewCosine([]float32{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	require.True(t, ok)
	for _, scale := range []float32{math.SmallestNonzeroFloat32, 0.123, 1e36} {
		raw := make([]byte, 4+len(q.vector))
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		raw[4], raw[len(raw)-1] = 129, 63
		got, ok := q.DistancePacked(Packed{raw, 8})
		require.True(t, ok)
		x, y := float64(-127*scale), float64(63*scale)
		assert.InDelta(t, 1-x/math.Sqrt(x*x+y*y), got, 1e-14)
	}
}

func packedSize(width, n int) int {
	if width == 8 {
		return n + 4
	}
	return n * width / 8
}

func TestUnpackVector(t *testing.T) {
	check := func(t *testing.T, width int, raw []byte, n int) {
		t.Helper()
		want, got := make([]float32, n+2), make([]float32, n+2)
		want[0], want[n+1] = 1, 2
		copy(got, want)
		unpackScalar(want[1:n+1], width, raw)
		Packed{raw, width}.Unpack(got[1 : n+1])
		for i, x := range want {
			if math.Float32bits(x) != math.Float32bits(got[i]) {
				assert.Equal(t, math.Float32bits(x), math.Float32bits(got[i]), "n=%d index=%d", n, i)
				return
			}
		}
	}
	t.Run("int8", func(t *testing.T) {
		raw := make([]byte, 1+4+255)[1:]
		for i := range raw[4:] {
			raw[4+i] = byte(i - 127)
		}
		for _, scale := range []float32{math.SmallestNonzeroFloat32, 0.123, 1} {
			binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
			for n := 0; n <= 255; n++ {
				check(t, 8, raw[:4+n], n)
			}
		}
	})
	t.Run("half", func(t *testing.T) {
		// Exercise every finite binary16 pattern, including signed zeros and subnormals.
		raw := make([]byte, 1, 1+2*65536)[1:]
		for i := range 65536 {
			if i&0x7c00 != 0x7c00 {
				raw = binary.LittleEndian.AppendUint16(raw, uint16(i))
			}
		}
		for n := range 65 {
			check(t, 16, raw[:2*n], n)
		}
		check(t, 16, raw, len(raw)/2)
	})
	t.Run("float", func(t *testing.T) {
		raw := make([]byte, 1, 33)[1:]
		for _, x := range []uint32{0, 0x80000000, 1, 0x7f7fffff, 0xff7fffff} {
			raw = binary.LittleEndian.AppendUint32(raw, x)
		}
		check(t, 32, raw, len(raw)/4)
	})
}

func BenchmarkUnpackVector(b *testing.B) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			name := fmt.Sprintf("VECTOR%d(%d)", width, n)
			raw := make([]byte, packedSize(width, n))
			require.True(b, Pack(raw, v, width))
			b.Run(name, func(b *testing.B) {
				b.Run("scalar", func(b *testing.B) {
					for b.Loop() {
						unpackScalar(v, width, raw)
					}
				})
				b.Run("dispatch", func(b *testing.B) {
					for b.Loop() {
						Packed{raw, width}.Unpack(v)
					}
				})
			})
		}
	}
}

func TestEncodeVector(t *testing.T) {
	check := func(t *testing.T, width int, v []float32) {
		t.Helper()
		want := make([]byte, packedSize(width, len(v)))
		got := make([]byte, len(want))
		valid := packScalar(v, width, want)
		require.Equal(t, valid, Pack(got, v, width))
		if valid {
			assert.Equal(t, want, got)
		}
	}
	for _, width := range []int{8, 16, 32} {
		t.Run(fmt.Sprintf("vector%d", width), func(t *testing.T) {
			for _, n := range []int{1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 96, 127, 768, 1537} {
				v := make([]float32, n)
				check(t, width, v)
				for i := range v {
					v[i] = float32(math.Sin(float64(i)))
				}
				check(t, width, v)
				for _, x := range []float32{math.Float32frombits(1 << 31), math.SmallestNonzeroFloat32, math.Nextafter32(65520, 0), 65520, -65520, math.MaxFloat32, float32(math.Inf(-1)), float32(math.NaN())} {
					for _, i := range []int{0, n / 2, n - 1} {
						old := v[i]
						v[i] = x
						check(t, width, v)
						v[i] = old
					}
				}
			}
		})
	}
	t.Run("rounding", func(t *testing.T) {
		for _, scale := range []float32{math.SmallestNonzeroFloat32, 0x1p-126, 0.123, 1, 49, 1e36} {
			v := []float32{127 * scale}
			for i := -127; i < 127; i++ {
				x := (float32(i) + 0.5) * scale
				v = append(v, math.Nextafter32(x, 0), x, math.Nextafter32(x, float32(math.Inf(1))))
			}
			check(t, 8, v)
		}
		// The rounded subnormal scale would yield +/-190 without clamping.
		tiny := 190 * float32(math.SmallestNonzeroFloat32)
		check(t, 8, []float32{tiny, -tiny})
	})
}

func TestPackedScalar(t *testing.T) {
	query := []float32{1, -2, 0, 3}
	for _, width := range []int{8, 16, 32} {
		raw := make([]byte, packedSize(width, len(query)))
		require.True(t, Pack(raw, []float32{3, -1, 4, 2}, width))
		values := make([]float32, len(query))
		Packed{raw, width}.Unpack(values)
		var scale float32
		if width == 8 {
			scale = math.Float32frombits(binary.LittleEndian.Uint32(raw))
			raw = raw[4:]
		}
		norm, dot := packedScalar(query, raw, width, scale)
		assert.Equal(t, scalar(values, values), norm)
		assert.Equal(t, scalar(query, values), dot)
	}
}
