package table

import (
	"encoding/binary"
	"math"
	"strings"
	"unsafe"

	"github.com/kelindar/table/internal/simd"
)

func encodeVector(input any, d definition) (cell, bool) {
	v, ok := input.([]float32)
	if !ok || len(v) != d.dims {
		return cell{}, false
	}
	raw := make([]byte, d.size)
	if !simd.Pack(raw, v, d.kind.vectorWidth()) {
		return cell{}, false
	}
	return binaryCell(d.kind, raw), true
}

// binaryCell takes ownership of a fresh buffer. No mutable alias may survive.
func binaryCell(kind Type, raw []byte) cell {
	return cell{Type: kind, Text: unsafe.String(unsafe.SliceData(raw), len(raw))}
}

func (d definition) validBinary(raw string) bool {
	if len(raw) != d.size {
		return false
	}
	switch d.kind {
	case TypeVector8:
		scale := math.Float32frombits(binary.LittleEndian.Uint32([]byte(raw[:4])))
		return scale > 0 && !math.IsInf(float64(scale*127), 0) && strings.IndexByte(raw[4:], 0x80) < 0
	case TypeVector16:
		return simd.Finite16(raw)
	case TypeVector32:
		return simd.Finite32(raw)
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
	packedVector(c.Type, []byte(c.Text)).Unpack(v)
	return v
}

func (kind Type) vectorWidth() int {
	switch kind {
	case TypeVector8:
		return 8
	case TypeVector16:
		return 16
	case TypeVector32:
		return 32
	}
	return 0
}

// packedVector borrows raw for scoring or decoding during the current row access.
func packedVector(kind Type, raw []byte) simd.Packed {
	return simd.Packed{Data: raw, Width: kind.vectorWidth()}
}
