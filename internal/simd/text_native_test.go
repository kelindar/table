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

func TestEscapedField(t *testing.T) {
	if !simdVector {
		t.Skip("SIMD unavailable")
	}
	for n := 0; n < 128; n++ {
		prefix := `{"x":"` + strings.Repeat("x", n)
		assert.Zero(t, FieldOffset(prefix+`\`, "key"))
		for _, escape := range []string{`\n`, `\\`, `\"`, `\u0022`, `\\\",\"key\":123`, strings.Repeat(`\n`, 32)} {
			doc := prefix + escape + `","key":42}`
			assert.Equal(t, len(doc)-3, FieldOffset(doc, "key"))
		}
	}
	assert.Zero(t, FieldOffset(`{"\u0061":0,"a":1}`, "a"))
}

func TestWideField(t *testing.T) {
	const key = "target"
	if !simdVector {
		t.Skip("SIMD unavailable")
	}
	prefix := `{"padding":"` + strings.Repeat("x", 80) + `",`
	for _, tc := range []struct{ tail, key string }{
		{`"target":7}`, key},
		{`"target":7,"target":8}`, key},
		{`"child":{"target":1},"target":7}`, key},
		{`"list":[{"target":1}],"target":7}`, key},
		{`"note":"target","target":7}`, key},
		{`"note":"\\"target\\":1","target":7}`, key},
		{`"\\u0074arget":1,"target":7}`, key},
		{`"x":"value","target":7}`, `x":"value","target`},
		{`"a\\nb":1,"target":7}`, `a\\nb`},
		{`"":1}`, ""},
	} {
		doc := prefix + tc.tail
		assert.Equal(t, int(fieldSIMD(doc, tc.key)), FieldOffset(doc, tc.key), tc.tail)
	}
}
