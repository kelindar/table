//go:build noasm || (!amd64 && !arm64)

package simd

func dot(a, b []float32) float64 { return scalar(a, b) }

func fused(a, b []float32) (norm2, product float64) { return fusedScalar(a, b) }
