package simd

import "unicode/utf8"

// IsASCII reports whether every byte is below 0x80.
func IsASCII(s string) bool { return ascii(s) }

func asciiScalar(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// RuneCount preserves Go's handling of invalid UTF-8.
func RuneCount(s string) int {
	// Short strings cost less to count directly than to dispatch to assembly.
	if len(s) >= 32 && IsASCII(s) {
		return len(s)
	}
	return utf8.RuneCountInString(s)
}

// FieldOffset locates a top-level value in a compact JSON object. A zero
// offset requests a full parser lookup, including on unsupported CPUs.
// The caller supplies valid JSON. Neither string is retained.
func FieldOffset(doc, key string) int { return fieldOffset(doc, key) }
