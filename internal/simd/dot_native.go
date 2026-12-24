//go:build !noasm && (amd64 || arm64)

package simd

import "golang.org/x/sys/cpu"

var (
	simdVector  = cpu.ARM64.HasASIMD || cpu.X86.HasAVX2
	simdHalf    = cpu.ARM64.HasASIMD || (cpu.X86.HasAVX2 && cpu.X86.HasF16C)
	accelerated = cpu.ARM64.HasASIMD || (cpu.X86.HasAVX2 && cpu.X86.HasFMA)
)

func dot(a, b []float32) float64 {
	if accelerated {
		return dotSIMD(a, b)
	}
	return scalar(a, b)
}

func fused(a, b []float32) (norm2, product float64) {
	if accelerated {
		var out [2]float64
		fusedSIMD(a, b, out[:])
		return out[0], out[1]
	}
	return fusedScalar(a, b)
}

func packed(a []float32, raw []byte, width int, scale float32) (norm2, product float64) {
	if !accelerated || (width == 16 && !simdHalf) {
		return packedScalar(a, raw, width, scale)
	}
	var out [2]float64
	switch width {
	case 8:
		packed8(a, raw, out[:], scale)
	case 16:
		packed16(a, raw, out[:])
	case 32:
		packed32(a, raw, out[:])
	}
	return out[0], out[1]
}
