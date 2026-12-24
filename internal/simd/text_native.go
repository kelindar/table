//go:build !noasm && (amd64 || arm64)

package simd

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
