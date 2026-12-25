package simd

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFinite(t *testing.T) {
	for _, tc := range []struct {
		name            string
		size            int
		valid, fallback func(string) bool
		finite, invalid []uint32
	}{
		{"half", 2, Finite16, scalar16, []uint32{0, 0x8000, 1, 0x7bff, 0xfbff}, []uint32{0x7c00, 0xfc00, 0x7c01, 0xffff}},
		{"float", 4, Finite32, scalar32, []uint32{0, 0x80000000, 1, 0x7f7fffff, 0xff7fffff}, []uint32{0x7f800000, 0xff800000, 0x7f800001, 0xffffffff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.False(t, tc.valid("x"))
			for _, n := range []int{1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 769} {
				// Slice the string after conversion so that the SIMD load is unaligned.
				raw := make([]byte, 1+tc.size*n)
				put := func(i int, x uint32) {
					if tc.size == 2 {
						binary.LittleEndian.PutUint16(raw[1+2*i:], uint16(x))
					} else {
						binary.LittleEndian.PutUint32(raw[1+4*i:], x)
					}
				}
				for i := range n {
					put(i, tc.finite[i%len(tc.finite)])
				}
				require.True(t, tc.valid(string(raw)[1:]))
				require.True(t, tc.fallback(string(raw)[1:]))
				for i := range n {
					put(i, tc.invalid[i%len(tc.invalid)])
					require.False(t, tc.valid(string(raw)[1:]), "length %d index %d", n, i)
					require.False(t, tc.fallback(string(raw)[1:]))
					put(i, 0)
				}
			}
		})
	}
}
