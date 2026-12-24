//go:build noasm || (!amd64 && !arm64)

package simd

import "unicode/utf8"

func countRunes(s string) int               { return utf8.RuneCountInString(s) }
func base64Prefix(s string, dst []byte) int { return 0 }
