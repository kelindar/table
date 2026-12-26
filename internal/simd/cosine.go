// Package simd accelerates vector and text operations using native kernels or portable Go.
package simd

import (
	"math"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/dot.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/dot.c -p simd -o . -a avx2 -O3 -l -s _amd64

// Cosine owns its vector and precomputes the squared norm once per scan.
type Cosine struct {
	vector []float32
	norm2  float64
}

// Norm returns the Euclidean length, using the same SIMD kernel as cosine.
func Norm(v []float32) float64 { return math.Sqrt(dot(v, v)) }

// Dot returns the inner product of equally sized vectors.
func Dot(a, b []float32) float64 {
	if len(a) != len(b) {
		panic("vector dimension mismatch")
	}
	return dot(a, b)
}

// L2 computes Euclidean distance. Direct subtraction avoids cancellation
// for vectors close enough that the norms and dot product round alike.
func L2(a, b []float32) float64 {
	if len(a) != len(b) {
		panic("vector dimension mismatch")
	}
	var sum float64
	for i, x := range a {
		d := float64(x) - float64(b[i])
		sum += d * d
	}
	return math.Sqrt(sum)
}

// NewCosine rejects zero and non-finite vectors.
func NewCosine(v []float32) (Cosine, bool) {
	norm2 := dot(v, v)
	if !(norm2 > 0) || math.IsInf(norm2, 0) {
		return Cosine{}, false
	}
	padded := make([]float32, Padded(len(v)))
	copy(padded, v)
	return Cosine{padded[:len(v)], norm2}, true
}

// Distance returns 1 minus the cosine, or false for incompatible vectors.
func (q Cosine) Distance(v []float32) (float64, bool) {
	if len(v) != len(q.vector) {
		return 0, false
	}
	return q.distance(fused(q.vector, v))
}

func (q Cosine) distance(norm2, product float64) (float64, bool) {
	if !(norm2 > 0) || math.IsInf(norm2, 0) {
		return 0, false
	}
	similarity := product / math.Sqrt(q.norm2*norm2)
	return max(0, min(2, 1-similarity)), true
}

func scalar(a, b []float32) float64 {
	var sum float64
	for i, x := range a {
		sum += float64(x) * float64(b[i])
	}
	return sum
}

func fusedScalar(a, b []float32) (norm2, product float64) {
	for i, x := range a {
		y := float64(b[i])
		norm2 += y * y
		product += float64(x) * y
	}
	return norm2, product
}
