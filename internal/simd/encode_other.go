//go:build noasm || (!amd64 && !arm64)

package simd

func packVector(v []float32, width int, raw []byte) bool {
	return packScalar(v, width, raw)
}
