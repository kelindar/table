// Package cosine computes cosine distance between finite float32 vectors.
package cosine

import (
	"math"
	"slices"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/dot.c -p cosine -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/dot.c -p cosine -o . -a avx2 -O3 -l -s _amd64

// Query owns its vector and precomputes the squared norm once per scan.
type Query struct {
	vector []float32
	norm2  float64
}

// New rejects zero and non-finite vectors.
func New(v []float32) (Query, bool) {
	norm2 := dot(v, v)
	if !(norm2 > 0) || math.IsInf(norm2, 0) {
		return Query{}, false
	}
	return Query{slices.Clone(v), norm2}, true
}

// Distance returns 1 minus the cosine, or false for incompatible vectors.
func (q Query) Distance(v []float32) (float64, bool) {
	if len(v) != len(q.vector) {
		return 0, false
	}
	return q.distance(fused(q.vector, v))
}

func (q Query) distance(norm2, product float64) (float64, bool) {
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
