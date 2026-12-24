package cosine

import (
	"encoding/binary"
	"math"

	"github.com/x448/float16"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/packed.c -p cosine -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/packed.c -p cosine -o . -a avx2 -m f16c -O3 -l -s _amd64

// Packed borrows a validated little-endian vector from the current row.
// Data is read-only until the next reader access. Width is in bits.
type Packed struct {
	Data  []byte
	Width int
}

// DistancePacked scores v without retaining its bytes or expanding it into a slice.
func (q Query) DistancePacked(v Packed) (float64, bool) {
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
