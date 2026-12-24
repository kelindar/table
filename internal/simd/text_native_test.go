//go:build !noasm && (amd64 || arm64)

package simd

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFieldOffset(t *testing.T) {
	if !simdVector {
		t.Skip("SIMD unavailable")
	}
	for n := 0; n <= 128; n++ {
		prefix := `{"a":"` + strings.Repeat(",", n)
		doc := prefix + `","b":true,"key":42}`
		assert.Equal(t, len(doc)-3, FieldOffset(doc, "key"))
		assert.Zero(t, FieldOffset(prefix+`\","key":42}`, "key"))
		assert.Zero(t, FieldOffset(doc, "missing"))
		for i := 0; i <= len(doc)-3; i++ {
			assert.Zero(t, FieldOffset(doc[:i], "key"))
		}
	}
}
