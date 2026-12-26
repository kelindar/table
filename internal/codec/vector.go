package codec

import (
	"encoding/binary"

	"github.com/kelindar/floats"
	"github.com/kelindar/table/internal/simd"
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
	}
	return 0
}

// Encode packs input into an immutable string without retaining the input.
func (w Vector) Encode(input any, dims int) (string, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != dims || dims <= 0 {
		return "", false
	}
	if n := simd.Padded(dims); w != 16 && n != dims {
		padded := make([]float32, n)
		copy(padded, v)
		v = padded
	}
	b := make([]byte, w.Size(dims))
	switch w {
	case 4:
		floats.NewQ4(len(v), b).Encode(v)
	case 8:
		floats.NewQ8(len(v), b).Encode(v)
	case 16:
		floats.NewFP16(dims, b).Encode(v)
	default:
		return "", false
	}
	raw := Borrow(b)
	if !w.Valid(raw, dims) {
		return "", false
	}
	return raw, true
}

// Valid rejects nonfinite binary16 values and block scales. Padded
// coordinates must be zero so they cannot affect cosine or norm.
func (w Vector) Valid(raw string, dims int) bool {
	if dims <= 0 || len(raw) != w.Size(dims) {
		return false
	}
	if w == 16 {
		return simd.Finite16(raw)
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
