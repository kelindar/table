package simd

import (
	"testing"

	"github.com/kelindar/floats"
	"github.com/stretchr/testify/require"
)

func TestPackedQuery(t *testing.T) {
	input := []float32{1, 2, 3}
	q, ok := NewCosine(input)
	require.True(t, ok)
	clear(input)
	require.Equal(t, []float32{1, 2, 3}, q.Query(16))
	require.Equal(t, []float32{1, 2, 3}, q.Query(32))
	require.Len(t, q.Query(8), 32)
	require.Equal(t, make([]float32, 29), q.Query(4)[3:])
	v := Packed{Data: make([]byte, floats.SizeQ8(32)), Width: 8, Dims: 3}
	dst := make([]float32, 0, 32)
	got := v.Decode(dst)
	require.Equal(t, input, got)
	require.Same(t, &dst[:1][0], &got[0])
	_, ok = q.DistancePacked(v)
	require.False(t, ok)
	v.Dims++
	_, ok = q.DistancePacked(v)
	require.False(t, ok)
}
