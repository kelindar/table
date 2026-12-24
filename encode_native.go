//go:build !noasm && (amd64 || arm64)

package table

import (
	"encoding/binary"
	"math"
)

//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/encode.c -p table -o . -a arm64 -O3 -l -s _arm64
//go:generate go run github.com/kelindar/gocc/cmd/gocc@v0.4.0 csrc/encode.c -p table -o . -a avx2 -m f16c -O3 -l -s _amd64

func packVector(v []float32, kind Type, raw []byte) bool {
	switch {
	case kind == TypeVector8 && simdVector:
		peak := peakSIMD(v)
		if peak > math.Float32bits(math.MaxFloat32) {
			return false
		}
		scale := vectorScale(math.Float32frombits(peak))
		binary.LittleEndian.PutUint32(raw, math.Float32bits(scale))
		dst := raw[4 : 4+len(v) : len(raw)]
		// Subnormal scales can round down far enough to require clamping.
		if scale < 0x1p-126 {
			quantize(v, dst, scale)
			return true
		}
		// Bias the reciprocal upward by one float64 ULP so exact half-integers
		// still round away from zero. Distinct float32 ratios are much farther
		// from the rounding boundary than this adjustment.
		inv := math.Nextafter(1/float64(scale), math.Inf(1))
		encode8(v, dst, inv)
		return true
	case kind == TypeVector16 && simdHalf:
		// 65520 is the first magnitude that rounds to infinity in binary16.
		return encode16(v, raw[:2*len(v):len(raw)]) < math.Float32bits(65520)
	case kind == TypeVector32 && simdVector:
		return encode32(v, raw[:4*len(v):len(raw)]) <= math.Float32bits(math.MaxFloat32)
	default:
		return packScalar(v, kind, raw)
	}
}
