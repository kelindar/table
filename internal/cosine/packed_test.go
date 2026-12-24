package cosine

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPacked(t *testing.T) {
	q, ok := New([]float32{1, 0})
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
	q, ok := New([]float32{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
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
