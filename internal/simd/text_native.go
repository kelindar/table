//go:build !noasm && (amd64 || arm64)

package simd

import "unsafe"

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/text.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/text.c -p simd -o . -a avx2 -O3 -l -s _amd64

func ascii(s string) bool {
	if simdVector {
		return highBit(s) == 0
	}
	return asciiScalar(s)
}

func fieldOffset(doc, key string) int {
	if simdVector {
		return int(fieldSIMD(doc, key))
	}
	return 0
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
