//go:build !noasm && (amd64 || arm64)

package simd

import (
	"unicode/utf8"

	"golang.org/x/sys/cpu"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/codec.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/codec.c -p simd -o . -a avx2 -O3 -l -s _amd64

func countRunes(s string) int {
	if simdVector && (cpu.ARM64.HasASIMD || cpu.X86.HasPOPCNT) {
		if count := int(countUTF8(s)); count > 0 {
			// The final lead byte may be incomplete. Recount from that byte
			// so truncated and malformed tails count exactly as in Go.
			i := len(s)/16*16 - 1
			for i > 0 && !utf8.RuneStart(s[i]) {
				i--
			}
			return count - 1 + utf8.RuneCountInString(s[i:])
		}
	}
	return utf8.RuneCountInString(s)
}

func base64Prefix(s string, dst []byte) int {
	if simdVector && len(s) >= 16 {
		return int(encodeBase64(s, &dst[0]))
	}
	return 0
}
