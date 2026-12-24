//go:build noasm || (!amd64 && !arm64)

package table

func packVector(v []float32, kind Type, raw []byte) bool {
	return packScalar(v, kind, raw)
}
