//go:build noasm || (!amd64 && !arm64)

package simd

import "slices"

func extrema(values []float64) (float64, float64) { return slices.Min(values), slices.Max(values) }
