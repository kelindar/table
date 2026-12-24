//go:build noasm || (!amd64 && !arm64)

package cosine

func dot(a, b []float32) float64 { return scalar(a, b) }
