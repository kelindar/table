//go:build !noasm && (amd64 || arm64)

package simd

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/validate.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/validate.c -p simd -o . -a avx2 -O3 -l -s _amd64

func finite16(raw string) bool {
	if simdVector {
		return invalid16(raw) == 0
	}
	return scalar16(raw)
}

func finite32(raw string) bool {
	if simdVector {
		return invalid32(raw) == 0
	}
	return scalar32(raw)
}
