//go:build !noasm && (amd64 || arm64)

package simd

import "golang.org/x/sys/cpu"

var (
	simdVector  = cpu.ARM64.HasASIMD || cpu.X86.HasAVX2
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
