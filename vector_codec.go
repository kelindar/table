package table

import (
	"encoding/binary"
	"math"
	"unsafe"

	"github.com/kelindar/table/internal/cosine"
	"github.com/x448/float16"
)

func encodeVector(input any, d definition) (cell, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != d.dims {
		return cell{}, false
	}
	raw := make([]byte, d.size)
	if !packVector(v, d.kind, raw) {
		return cell{}, false
	}
	// Only the cell retains this fresh buffer. Neither the caller's vector
	// nor a mutable alias of raw escapes the encoder.
	return cell{Type: d.kind, Text: unsafe.String(unsafe.SliceData(raw), len(raw))}, true
}

func packScalar(v []float32, kind Type, raw []byte) bool {
	switch kind {
	case TypeVector8:
		var peak float64
		for _, x := range v {
			peak = max(peak, math.Abs(float64(x)))
		}
		if _, ok := finite(peak); !ok {
			return false
		}
		scale := vectorScale(float32(peak))
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		quantize(v, raw[4:], scale)
	case TypeVector16:
		for i, x := range v {
			h := float16.Fromfloat32(x)
			if !h.IsFinite() {
				return false
			}
			binary.LittleEndian.PutUint16(raw[2*i:], h.Bits())
		}
	case TypeVector32:
		for i, x := range v {
			if _, ok := finite(float64(x)); !ok {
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

func (d definition) validBinary(raw []byte) bool {
	if len(raw) != d.size {
		return false
	}
	switch d.kind {
	case TypeVector8:
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		if !(scale > 0) || math.IsInf(float64(scale*127), 0) {
			return false
		}
		for _, x := range raw[4:] {
			if x == 128 {
				return false
			}
		}
	case TypeVector16:
		for len(raw) > 0 {
			if !float16.Frombits(binary.LittleEndian.Uint16(raw)).IsFinite() {
				return false
			}
			raw = raw[2:]
		}
	case TypeVector32:
		for len(raw) > 0 {
			if _, ok := finite(float64(math.Float32frombits(binary.LittleEndian.Uint32(raw)))); !ok {
				return false
			}
			raw = raw[4:]
		}
	}
	return true
}

// decodeVector only receives validated cells and returns caller-owned slices.
func decodeVector(c cell) []float32 {
	n := len(c.Text)
	switch c.Type {
	case TypeVector8:
		n -= 4
	case TypeVector16:
		n /= 2
	case TypeVector32:
		n /= 4
	}
	v := make([]float32, n)
	unpackVector(v, c.Type, []byte(c.Text))
	return v
}

func unpackScalar(v []float32, kind Type, raw []byte) {
	switch kind {
	case TypeVector8:
		scale := math.Float32frombits(binary.LittleEndian.Uint32(raw))
		for i, x := range raw[4:] {
			v[i] = float32(int8(x)) * scale
		}
	case TypeVector16:
		for i := range v {
			v[i] = float16.Frombits(binary.LittleEndian.Uint16(raw[2*i:])).Float32()
		}
	case TypeVector32:
		for i := range v {
			v[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
		}
	}
}

// packedVector borrows raw for scoring without materializing the components.
func packedVector(kind Type, raw []byte) cosine.Packed {
	switch kind {
	case TypeVector8:
		return cosine.Packed{Data: raw, Width: 8}
	case TypeVector16:
		return cosine.Packed{Data: raw, Width: 16}
	case TypeVector32:
		return cosine.Packed{Data: raw, Width: 32}
	}
	return cosine.Packed{}
}
