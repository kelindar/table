//go:build !noasm && (amd64 || arm64)

package simd

import (
	"encoding/binary"
	"math"
	"unsafe"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/unpack.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/unpack.c -p simd -o . -a avx2 -m f16c -O3 -l -s _amd64

// unpackVector writes validated packed components into an exact-size buffer.
func unpackVector(v []float32, width int, raw []byte) {
	switch {
	case width == 8 && simdVector:
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		unpackInt8(v, raw[4:4+len(v):len(raw)], scale)
	case width == 16 && simdHalf:
		unpackHalf(v, raw[:2*len(v):len(raw)])
	case width == 32:
		// Both targets are little-endian. Only the destination is float-aligned.
		copy(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(v))), 4*len(v)), raw)
	default:
		unpackScalar(v, width, raw)
	}
}
