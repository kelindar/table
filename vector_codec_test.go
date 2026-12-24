package table

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/kelindar/table/internal/cosine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnpackVector(t *testing.T) {
	check := func(t *testing.T, kind Type, raw []byte, n int) {
		t.Helper()
		want, got := make([]float32, n+2), make([]float32, n+2)
		want[0], want[n+1] = 1, 2
		copy(got, want)
		unpackScalar(want[1:n+1], kind, raw)
		unpackVector(got[1:n+1], kind, raw)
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
				check(t, TypeVector8, raw[:4+n], n)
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
			check(t, TypeVector16, raw[:2*n], n)
		}
		check(t, TypeVector16, raw, len(raw)/2)
	})
	t.Run("float", func(t *testing.T) {
		raw := make([]byte, 1, 33)[1:]
		for _, x := range []uint32{0, 0x80000000, 1, 0x7f7fffff, 0xff7fffff} {
			raw = binary.LittleEndian.AppendUint32(raw, x)
		}
		check(t, TypeVector32, raw, len(raw)/4)
	})
}

func BenchmarkUnpackVector(b *testing.B) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			c, ok := encodeVector(v, d)
			if !ok {
				b.Fatal("encode vector")
			}
			raw := []byte(c.Text)
			b.Run(name, func(b *testing.B) {
				b.Run("scalar", func(b *testing.B) {
					for b.Loop() {
						unpackScalar(v, d.kind, raw)
					}
				})
				b.Run("dispatch", func(b *testing.B) {
					for b.Loop() {
						unpackVector(v, d.kind, raw)
					}
				})
			})
		}
	}
}

func TestPackedDistance(t *testing.T) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65, 768, 1537} {
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			a, v := make([]float32, n), make([]float32, n)
			for i := range a {
				a[i] = float32(math.Cos(float64(i)))
				v[i] = float32(math.Sin(float64(i) + 0.37))
			}
			q, ok := cosine.New(a)
			require.True(t, ok)
			c, ok := encodeVector(v, d)
			require.True(t, ok)
			raw := append([]byte{0}, c.Text...)[1:]
			unpackScalar(v, d.kind, raw)
			want, ok := q.Distance(v)
			require.True(t, ok)
			got, ok := q.DistancePacked(packedVector(d.kind, raw))
			require.True(t, ok, name)
			assert.InDelta(t, want, got, 1e-13, name)
		}
	}
}

func BenchmarkPackedDistance(b *testing.B) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			q, ok := cosine.New(v)
			require.True(b, ok)
			c, ok := encodeVector(v, d)
			require.True(b, ok)
			raw := append([]byte{0}, c.Text...)[1:]
			b.Run(name+"/unpack", func(b *testing.B) {
				for b.Loop() {
					unpackVector(v, d.kind, raw)
					q.Distance(v)
				}
			})
			b.Run(name+"/packed", func(b *testing.B) {
				for b.Loop() {
					q.DistancePacked(packedVector(d.kind, raw))
				}
			})
		}
	}
}

func TestPackedReader(t *testing.T) {
	defs := mustFields(Schema{"v": "VECTOR16(2)"})
	v := []float32{1, -2}
	c, ok := encodeVector(v, defs["v"])
	require.True(t, ok)
	p := rowPayload{json: []byte(`{"v":0}`), data: []byte(c.Text)}
	var reader RowReader
	for _, row := range []Row{
		{schema: defs, payload: p.compress()},
		{schema: defs, editField: "v", editValue: c},
	} {
		reader.Reset(row)
		packed, ok := reader.Get[cosine.Packed]("v")
		require.True(t, ok)
		assert.Equal(t, 16, packed.Width)
		assert.Equal(t, p.data, packed.Data)
		assert.Nil(t, reader.vector)
	}
	reader.Reset(Row{schema: defs, payload: p.compress()})
	got, ok := reader.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, v, got)
}
