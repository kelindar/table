//go:build !noasm && (amd64 || arm64)

package simd

import (
	"strings"
	"unsafe"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/text.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/text.c -p simd -o . -a avx2 -O3 -l -s _amd64

func ascii(s string) bool {
	if simdVector {
		return highBit(s) == 0
	}
	return asciiScalar(s)
}

func fieldOffset(doc, key string) int {
	if !simdVector {
		return 0
	}
	// For wide, flat objects, search for the key before walking individual
	// fields. Escapes can hide an earlier spelling and nested keys can
	// shadow a top-level key, so keep the structural scan for both.
	if len(doc) > 64 && len(key) > 0 && doc[0] == '{' && doc[2] != key[0] {
		i := strings.Index(doc, key)
		if i < 0 {
			return 0
		}
		end := i + len(key)
		if i >= 2 && end+2 < len(doc) && doc[i-1] == '"' && doc[end:end+2] == `":` &&
			strings.IndexByte(key, '"') < 0 && strings.IndexByte(doc[1:end], '\\') < 0 &&
			strings.IndexByte(doc[1:i], '{') < 0 && strings.IndexByte(doc[1:i], '[') < 0 {
			return end + 2
		}
	}
	return int(fieldSIMD(doc, key))
}

func changeCase(s string, upper bool) string {
	if !simdVector || len(s) < 16 {
		return scalarCase(s, upper)
	}
	flags := caseFlags(s)
	if flags&128 != 0 {
		return scalarCase(s, upper)
	}
	start, mask := uint32('A'), uint32(1)
	if upper {
		start, mask = 'a', 2
	}
	if flags&mask == 0 {
		return s
	}
	buf := make([]byte, len(s))
	convertASCII(s, &buf[0], start)
	// The kernel fills the entire private buffer and retains no pointer.
	return unsafe.String(&buf[0], len(buf))
}

func plainJSON(s string) bool {
	if simdVector {
		return needsEscape(s) == 0
	}
	return plainScalar(s)
}
