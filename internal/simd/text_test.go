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
		assert.True(t, asciiScalar(s))
		assert.Equal(t, n, RuneCount(s))
		for _, suffix := range []string{"é界", "\xff", "\x80"} {
			for _, text := range []string{s + suffix, suffix + s, s + suffix + s} {
				assert.False(t, IsASCII(text))
				assert.False(t, asciiScalar(text))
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

func TestCaseConversion(t *testing.T) {
	for n := 0; n <= 260; n++ {
		s := strings.Repeat("Az[\\]^_\x60aZ{}~09!", n/16+1)[:n]
		for _, v := range []string{s, strings.ToLower(s), strings.ToUpper(s), s + "É界Σ", s + "\xff", "è" + s} {
			assert.Equal(t, strings.ToLower(v), ToLower(v))
			assert.Equal(t, strings.ToUpper(v), ToUpper(v))
		}
	}
}

func TestPlainJSON(t *testing.T) {
	for i := 0; i < 256; i++ {
		for _, n := range []int{0, 15, 16, 31, 32, 63, 64, 127, 128} {
			s := strings.Repeat("a", n) + string(byte(i))
			assert.Equal(t, plainScalar(s), PlainJSON(s))
			s += strings.Repeat("A", 128)
			assert.Equal(t, plainScalar(s), PlainJSON(s))
			assert.Equal(t, strings.ToLower(s), ToLower(s))
			assert.Equal(t, strings.ToUpper(s), ToUpper(s))
		}
	}
}
