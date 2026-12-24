package simd

import "slices"

// Extrema returns the minimum and maximum of a nonempty block of finite values.
func Extrema(values []float64) (float64, float64) {
	if len(values) >= 16 {
		return extrema(values)
	}
	return slices.Min(values), slices.Max(values)
}
