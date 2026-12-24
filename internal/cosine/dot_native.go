//go:build !noasm && (amd64 || arm64)

package cosine

import "golang.org/x/sys/cpu"

var accelerated = cpu.ARM64.HasASIMD || (cpu.X86.HasAVX2 && cpu.X86.HasFMA)

func dot(a, b []float32) float64 {
	if accelerated {
		return dotSIMD(a, b)
	}
	return scalar(a, b)
}
