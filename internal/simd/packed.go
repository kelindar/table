package simd

import (
	"math"

	"github.com/kelindar/floats"
)

// Packed borrows validated bytes. Dims excludes the final block's padding.
type Packed struct {
	Data  []byte
	Width int
	Dims  int
}

// Padded returns the number of components in complete GGML blocks.
func Padded(n int) int {
	return (n + floats.QBlockSize - 1) &^ (floats.QBlockSize - 1)
}

// Decode reuses dst when possible and hides padding from callers.
func (v Packed) Decode(dst []float32) []float32 {
	n := v.Dims
	if v.Width != 16 {
		n = Padded(n)
	}
	if cap(dst) < n {
		dst = make([]float32, n)
	}
	dst = dst[:n]
	switch v.Width {
	case 4:
		floats.NewQ4(n, v.Data).Decode(dst)
	case 8:
		floats.NewQ8(n, v.Data).Decode(dst)
	case 16:
		floats.NewFP16(n, v.Data).Decode(dst)
	}
	return dst[:v.Dims]
}

// Query returns the owned query with zero padding for quantized rows.
func (q Cosine) Query(width int) []float32 {
	if width == 16 {
		return q.vector
	}
	return q.vector[:cap(q.vector)]
}

// DistancePacked scores one borrowed row. Zero norms have no cosine.
func (q Cosine) DistancePacked(v Packed) (float64, bool) {
	if v.Dims != len(q.vector) {
		return 0, false
	}
	x := q.Query(v.Width)
	var score float32
	switch v.Width {
	case 4:
		score = floats.NewQ4(len(x), v.Data).Cosine(x)
	case 8:
		score = floats.NewQ8(len(x), v.Data).Cosine(x)
	case 16:
		score = floats.NewFP16(len(x), v.Data).Cosine(x)
	default:
		return 0, false
	}
	return 1 - float64(score), !math.IsNaN(float64(score))
}
