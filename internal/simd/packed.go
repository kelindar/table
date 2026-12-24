package simd

import (
	"encoding/binary"
	"math"

	"github.com/x448/float16"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/packed.c -p simd -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/packed.c -p simd -o . -a avx2 -m f16c -O3 -l -s _amd64

// Packed borrows a validated little-endian vector from the current row.
// Data is read-only until the next reader access. Width is in bits.
type Packed struct {
	Data  []byte
	Width int
}

// DistancePacked scores v without retaining its bytes or expanding it into a slice.
func (q Cosine) DistancePacked(v Packed) (float64, bool) {
	n := len(q.vector)
	raw := v.Data
	var scale float32
	switch {
	case v.Width == 8 && len(raw) == n+4:
		scale = math.Float32frombits(binary.LittleEndian.Uint32(raw))
		raw = raw[4:]
	case v.Width == 16 && len(raw) == 2*n, v.Width == 32 && len(raw) == 4*n:
		// These formats have no scale prefix.
	default:
		return 0, false
	}
	return q.distance(packed(q.vector, raw, v.Width, scale))
}

func packedScalar(a []float32, raw []byte, width int, scale float32) (norm2, product float64) {
	for i, x := range a {
		var y float32
		switch width {
		case 8:
			y = float32(int8(raw[i])) * scale
		case 16:
			y = float16.Frombits(binary.LittleEndian.Uint16(raw[2*i:])).Float32()
		case 32:
			y = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
		}
		norm2 += float64(y) * float64(y)
		product += float64(x) * float64(y)
	}
	return norm2, product
}

// Pack writes v into an exact-size little-endian buffer for the given bit
// width. It retains neither slice. Discard dst if the input is not representable.
func Pack(dst []byte, v []float32, width int) bool {
	return packVector(v, width, dst)
}

// Unpack decodes a validated vector into an exact-size caller-owned slice.
func (p Packed) Unpack(dst []float32) {
	unpackVector(dst, p.Width, p.Data)
}

func packScalar(v []float32, width int, raw []byte) bool {
	switch width {
	case 8:
		var peak float64
		for _, x := range v {
			peak = max(peak, math.Abs(float64(x)))
		}
		if math.IsNaN(peak) || math.IsInf(peak, 0) {
			return false
		}
		scale := vectorScale(float32(peak))
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		quantize(v, raw[4:], scale)
	case 16:
		for i, x := range v {
			h := float16.Fromfloat32(x)
			if !h.IsFinite() {
				return false
			}
			binary.LittleEndian.PutUint16(raw[2*i:], h.Bits())
		}
	case 32:
		for i, x := range v {
			if math.Float32bits(x)&0x7fffffff >= 0x7f800000 {
				return false
			}
			binary.LittleEndian.PutUint32(raw[4*i:], math.Float32bits(x))
		}
	default:
		return false
	}
	return true
}

// Keep the scale positive even for subnormals and ensure multiplying
// it by 127 cannot overflow float32.
func vectorScale(peak float32) float32 {
	scale := max(float32(float64(peak)/127), float32(math.SmallestNonzeroFloat32))
	if math.IsInf(float64(scale*127), 0) {
		return math.Nextafter32(scale, 0)
	}
	return scale
}

// Symmetric quantization reserves -128.
func quantize(v []float32, dst []byte, scale float32) {
	for i, x := range v {
		q := math.Round(float64(x) / float64(scale))
		dst[i] = byte(int8(max(-127, min(127, q))))
	}
}

func unpackScalar(v []float32, width int, raw []byte) {
	switch width {
	case 8:
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		for i, x := range raw[4:] {
			v[i] = float32(int8(x)) * scale
		}
	case 16:
		for i := range v {
			v[i] = float16.Frombits(binary.LittleEndian.Uint16(raw[2*i:])).Float32()
		}
	case 32:
		for i := range v {
			v[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
		}
	}
}
