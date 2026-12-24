package simd

import (
	"strings"
	"unicode/utf8"
)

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
	if len(s) < 32 {
		return utf8.RuneCountInString(s)
	}
	if IsASCII(s) {
		return len(s)
	}
	return countRunes(s)
}

// FieldOffset locates a top-level value in a compact JSON object. A zero
// offset requests a full parser lookup, including on unsupported CPUs.
// The caller supplies valid JSON. Neither string is retained.
func FieldOffset(doc, key string) int { return fieldOffset(doc, key) }

// ToLower matches strings.ToLower and reuses unchanged ASCII strings.
func ToLower(s string) string { return changeCase(s, false) }

// ToUpper matches strings.ToUpper and reuses unchanged ASCII strings.
func ToUpper(s string) string { return changeCase(s, true) }

func scalarCase(s string, upper bool) string {
	if upper {
		return strings.ToUpper(s)
	}
	return strings.ToLower(s)
}

// PlainJSON reports whether SJSON can quote s without escaping any bytes.
func PlainJSON(s string) bool {
	if len(s) >= 32 {
		return plainJSON(s)
	}
	return plainScalar(s)
}

func plainScalar(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < ' ' || s[i] > 127 || s[i] == '"' || s[i] == '\\' {
			return false
		}
	}
	return true
}
