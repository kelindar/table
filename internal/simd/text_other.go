//go:build noasm || (!amd64 && !arm64)

package simd

func ascii(s string) bool                    { return asciiScalar(s) }
func fieldOffset(doc, key string) int        { return 0 }
func changeCase(s string, upper bool) string { return scalarCase(s, upper) }
func plainJSON(s string) bool                { return plainScalar(s) }
