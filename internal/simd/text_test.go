package simd

import (
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
)

func TestASCII(t *testing.T) {
	for n := 0; n <= 260; n++ {
		s := strings.Repeat("a", n)
		assert.True(t, IsASCII(s))
		assert.Equal(t, n, RuneCount(s))
		for _, suffix := range []string{"é界", "\xff", "\x80"} {
			for _, text := range []string{s + suffix, suffix + s, s + suffix + s} {
				assert.False(t, IsASCII(text))
				assert.Equal(t, utf8.RuneCountInString(text), RuneCount(text))
			}
		}
	}
}

func BenchmarkRuneCount(b *testing.B) {
	for _, n := range []int{16, 256, 4096} {
		s := strings.Repeat("a", n)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.SetBytes(int64(n))
			for b.Loop() {
				RuneCount(s)
			}
		})
	}
}
