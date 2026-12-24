//go:build noasm || (!amd64 && !arm64)

package simd

func unpackVector(v []float32, width int, raw []byte) {
	unpackScalar(v, width, raw)
}
