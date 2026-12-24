package table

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
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65, 768, 1537} {
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			a, v := make([]float32, n), make([]float32, n)
			for i := range a {
				a[i] = float32(math.Cos(float64(i)))
				v[i] = float32(math.Sin(float64(i) + 0.37))
			}
			q, ok := simd.NewCosine(a)
			require.True(t, ok)
			c, ok := encodeVector(v, d)
			require.True(t, ok)
			raw := append([]byte{0}, c.Text...)[1:]
			packedVector(d.kind, raw).Unpack(v)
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
			q, ok := simd.NewCosine(v)
			require.True(b, ok)
			c, ok := encodeVector(v, d)
			require.True(b, ok)
			raw := append([]byte{0}, c.Text...)[1:]
			b.Run(name+"/unpack", func(b *testing.B) {
				for b.Loop() {
					packedVector(d.kind, raw).Unpack(v)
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
		packed, ok := reader.Get[simd.Packed]("v")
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

func TestEncodeVector(t *testing.T) {
	t.Run("ownership", func(t *testing.T) {
		for _, width := range []int{8, 16, 32} {
			_, d := parseType(fmt.Sprintf("VECTOR%d(3)", width))
			v := []float32{-1, 0, 1}
			c, ok := encodeVector(v, d)
			require.True(t, ok)
			assert.Equal(t, []float32{-1, 0, 1}, v)
			clear(v)
			assert.Equal(t, []float32{-1, 0, 1}, decodeVector(c))
		}
	})
}

func BenchmarkEncodeVector(b *testing.B) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			v := make([]float32, n)
			for i := range v {
				v[i] = float32(math.Sin(float64(i)))
			}
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					encodeVector(v, d)
				}
			})
		}
	}
}

func TestValidBinary(t *testing.T) {
	_, d := parseType("VECTOR8(65)")
	raw := make([]byte, d.size)
	for _, scale := range []float32{0, -1, math.MaxFloat32, float32(math.NaN()), float32(math.Inf(1))} {
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		assert.False(t, d.validBinary(string(raw)))
	}
	binary.LittleEndian.PutUint32(raw, math.Float32bits(math.SmallestNonzeroFloat32))
	assert.True(t, d.validBinary(string(raw)))
	for i := 4; i < len(raw); i++ {
		raw[i] = 0x80
		require.False(t, d.validBinary(string(raw)))
		raw[i] = 0x81
	}
	assert.True(t, d.validBinary(string(raw)))
	for _, width := range []int{8, 16, 32} {
		name, d := parseType(fmt.Sprintf("VECTOR%d(768)", width))
		c, ok := encodeVector(make([]float32, d.dims), d)
		require.True(t, ok)
		assert.False(t, d.validBinary(c.Text[1:]))
		assert.False(t, d.validBinary(c.Text+"x"))
		tbl := Table{fields: fields{"v": d}}
		seg := segment{ID: "segment", Mutations: []mutation{{ID: "row", Stamp: stamp{Physical: 1, Actor: "actor"}, Field: "v", Value: c}}}
		require.NoError(t, tbl.validateSegment(seg))
		assert.Zero(t, testing.AllocsPerRun(100, func() {
			if err := tbl.validateSegment(seg); err != nil {
				t.Fatal(err)
			}
		}), name)
	}
}

func BenchmarkValidBinary(b *testing.B) {
	for _, width := range []int{8, 16, 32} {
		for _, n := range []int{64, 768, 1536} {
			name, d := parseType(fmt.Sprintf("VECTOR%d(%d)", width, n))
			c, ok := encodeVector(make([]float32, n), d)
			require.True(b, ok)
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					d.validBinary(c.Text)
				}
			})
		}
	}
}
