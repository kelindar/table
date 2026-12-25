package codec

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/kelindar/table/internal/simd"
)

// Vector is the component width in bits of a packed vector.
type Vector int

// Size includes the scale prefix for 8-bit vectors.
func (w Vector) Size(dims int) int {
	switch w {
	case 8:
		return 4 + dims
	case 16:
		return 2 * dims
	case 32:
		return 4 * dims
	}
	return 0
}

// Encode packs input into an immutable string without retaining the input.
func (w Vector) Encode(input any, dims int) (string, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != dims || dims <= 0 {
		return "", false
	}
	size := w.Size(dims)
	if size == 0 {
		return "", false
	}
	raw := make([]byte, size)
	if !simd.Pack(raw, v, int(w)) {
		return "", false
	}
	return Borrow(raw), true
}

// Valid checks the size and components of a stored vector.
func (w Vector) Valid(raw string, dims int) bool {
	if dims <= 0 || len(raw) != w.Size(dims) {
		return false
	}
	switch w {
	case 8:
		scale := math.Float32frombits(binary.LittleEndian.Uint32([]byte(raw[:4])))
		return scale > 0 && !math.IsInf(float64(scale*127), 0) && strings.IndexByte(raw[4:], 0x80) < 0
	case 16:
		return simd.Finite16(raw)
	case 32:
		return simd.Finite32(raw)
	}
	return false
}

// Decode expands a validated vector into a caller-owned slice.
func (w Vector) Decode(raw string) []float32 {
	n := len(raw)
	switch w {
	case 8:
		n -= 4
	case 16:
		n /= 2
	case 32:
		n /= 4
	}
	v := make([]float32, n)
	w.Packed([]byte(raw)).Unpack(v)
	return v
}

// Packed borrows raw for scoring or decoding during the current row access.
func (w Vector) Packed(raw []byte) simd.Packed {
	return simd.Packed{Data: raw, Width: int(w)}
}
