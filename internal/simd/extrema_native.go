//go:build !noasm && (amd64 || arm64)

package simd

import "slices"

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/extrema.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/extrema.c -p simd -o . -a avx2 -O3 -l -s _amd64

func extrema(values []float64) (float64, float64) {
	if !simdVector {
		return slices.Min(values), slices.Max(values)
	}
	var out [2]float64
	extremaSIMD(values, out[:])
	return out[0], out[1]
}
