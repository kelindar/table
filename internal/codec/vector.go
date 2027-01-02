package codec

import (
	"encoding/binary"

	"github.com/kelindar/floats"
	"github.com/kelindar/table/internal/simd"
	"golang.org/x/sys/cpu"
)

// Vector is the nominal component width in bits.
type Vector int

// Size includes block scales and padding.
func (w Vector) Size(dims int) int {
	switch w {
	case 4:
		return floats.SizeQ4(simd.Padded(dims))
	case 8:
		return floats.SizeQ8(simd.Padded(dims))
	case 16:
		return floats.SizeFP16(dims)
	case 32:
		return floats.SizeFP32(dims)
	}
	return 0
}

// Encode packs input into an immutable string without retaining the input.
func (w Vector) Encode(input any, dims int) (string, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != dims || dims <= 0 {
		return "", false
	}
	if n := simd.Padded(dims); w < 16 && n != dims {
		padded := make([]float32, n)
		copy(padded, v)
		v = padded
	}
	var b []byte
	switch w {
	case 4:
		b = floats.NewQ4(v).Bytes()
	case 8:
		b = floats.NewQ8(v).Bytes()
	case 16:
		b = floats.NewFP16(v).Bytes()
	case 32:
		b = floats.NewFP32(v).Bytes()
		if cpu.IsBigEndian {
			for i := 0; i < len(b); i += 4 {
				binary.LittleEndian.PutUint32(b[i:], binary.NativeEndian.Uint32(b[i:]))
			}
		}
	default:
		return "", false
	}
	raw := Borrow(b)
	if !w.Valid(raw, dims) {
		return "", false
	}
	return raw, true
}

// Valid rejects nonfinite components and block scales. Padded
// coordinates must be zero so they cannot affect cosine or norm.
func (w Vector) Valid(raw string, dims int) bool {
	if dims <= 0 || len(raw) != w.Size(dims) {
		return false
	}
	switch w {
	case 16:
		return simd.Finite16(raw)
	case 32:
		return simd.Finite32(raw)
	}
	stride := w.Size(floats.QBlockSize)
	if stride == 0 {
		return false
	}
	for i := 0; i < len(raw); i += stride {
		if binary.LittleEndian.Uint16([]byte(raw[i:i+2]))&0x7c00 == 0x7c00 {
			return false
		}
	}
	if tail := dims % floats.QBlockSize; tail != 0 {
		last := raw[len(raw)-stride+2:]
		for i := tail; i < floats.QBlockSize; i++ {
			if w == 8 && last[i] != 0 || w == 4 && (last[i%16]>>(4*(i/16)))&15 != 8 {
				return false
			}
		}
	}
	return true
}

// Packed borrows raw for the current row access.
func (w Vector) Packed(raw []byte, dims int) simd.Packed {
	return simd.Packed{Data: raw, Width: int(w), Dims: dims}
}
