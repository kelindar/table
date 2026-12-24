//go:build noasm || (!amd64 && !arm64)

package simd

func finite16(raw string) bool { return scalar16(raw) }
func finite32(raw string) bool { return scalar32(raw) }
