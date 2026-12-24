//go:build noasm || (!amd64 && !arm64)

package table

func unpackVector(v []float32, kind Type, raw []byte) {
	unpackScalar(v, kind, raw)
}
