package table

import (
	"encoding/binary"
	"math"

	"github.com/kelindar/table/internal/cosine"
	"github.com/x448/float16"
)

func encodeVector(input any, d definition) (cell, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != d.dims {
		return cell{}, false
	}
	raw := make([]byte, 0, d.size)
	if d.kind == TypeVector8 {
		return quantize(v, raw)
	}
	for _, x := range v {
		if d.kind == TypeVector16 {
			h := float16.Fromfloat32(x)
			if !h.IsFinite() {
				return cell{}, false
			}
			raw = binary.LittleEndian.AppendUint16(raw, h.Bits())
		} else {
			if _, ok := finite(float64(x)); !ok {
				return cell{}, false
			}
			raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(x))
		}
	}
	return cell{Type: d.kind, Text: string(raw)}, true
}

// Symmetric quantization reserves -128. Keep the scale positive even for
// subnormals and ensure multiplying it by 127 cannot overflow float32.
func quantize(v []float32, raw []byte) (cell, bool) {
	var peak float64
	for _, x := range v {
		peak = max(peak, math.Abs(float64(x)))
	}
	if _, ok := finite(peak); !ok {
		return cell{}, false
	}
	scale := max(float32(peak/127), float32(math.SmallestNonzeroFloat32))
	if math.IsInf(float64(scale*127), 0) {
		scale = math.Nextafter32(scale, 0)
	}
	raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(scale))
	for _, x := range v {
		q := math.Round(float64(x) / float64(scale))
		raw = append(raw, byte(int8(max(-127, min(127, q)))))
	}
	return cell{Type: TypeVector8, Text: string(raw)}, true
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
