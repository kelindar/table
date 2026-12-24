//go:build !noasm && (amd64 || arm64)

package table

import (
	"encoding/binary"
	"math"
	"unsafe"

	"golang.org/x/sys/cpu"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/unpack.c -p table -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/unpack.c -p table -o . -a avx2 -m f16c -O3 -l -s _amd64

var (
	simdVector = cpu.ARM64.HasASIMD || cpu.X86.HasAVX2
	simdHalf   = cpu.ARM64.HasASIMD || (cpu.X86.HasAVX2 && cpu.X86.HasF16C)
)

// unpackVector writes validated packed components into an exact-size buffer.
func unpackVector(v []float32, kind Type, raw []byte) {
	switch {
	case kind == TypeVector8 && simdVector:
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		unpackInt8(v, raw[4:4+len(v):len(raw)], scale)
	case kind == TypeVector16 && simdHalf:
		unpackHalf(v, raw[:2*len(v):len(raw)])
	case kind == TypeVector32:
		// Both targets are little-endian. Only the destination is float-aligned.
		copy(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(v))), 4*len(v)), raw)
	default:
		unpackScalar(v, kind, raw)
	}
}
