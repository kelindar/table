//go:build noasm || (!amd64 && !arm64)

package simd

func ascii(s string) bool             { return asciiScalar(s) }
func fieldOffset(doc, key string) int { return 0 }
