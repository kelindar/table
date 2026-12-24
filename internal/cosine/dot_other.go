//go:build noasm || (!amd64 && !arm64)

package cosine

func dot(a, b []float32) float64 { return scalar(a, b) }

func fused(a, b []float32) (norm2, product float64) { return fusedScalar(a, b) }

func packed(a []float32, raw []byte, width int, scale float32) (norm2, product float64) {
	return packedScalar(a, raw, width, scale)
}
