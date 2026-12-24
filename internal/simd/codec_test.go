package simd

import (
	"encoding/base64"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
)

func TestBase64JSON(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	data := make([]byte, 4097)
	rng.Read(data)
	for i := 0; i <= len(data); i++ {
		s := data[len(data)-i:]
		assert.Equal(t, `"`+base64.StdEncoding.EncodeToString(s)+`"`, string(Base64JSON(string(s))), i)
	}
}

func TestRuneBoundaries(t *testing.T) {
	for n := 0; n < 128; n++ {
		prefix := strings.Repeat("a", n)
		for _, r := range []string{"é", "界", "🔥", "\xc0\x80", "\xc1\xbf", "\xe0\x9f\x80", "\xed\xa0\x80", "\xf0\x8f\xbf\xbf", "\xf4\x90\x80\x80", "\xf5\x80\x80\x80", "\x80", "\xff", "\xf4\x8f\xbf\xbf"} {
			for i := 1; i <= len(r); i++ {
				for _, s := range []string{prefix + r[:i], prefix + r[:i] + strings.Repeat("火é🦊", 12)} {
					assert.Equal(t, utf8.RuneCountInString(s), RuneCount(s), "%x", s)
				}
			}
		}
	}
}

func FuzzRuneCount(f *testing.F) {
	f.Add(strings.Repeat("Hi界😀", 12))
	f.Fuzz(func(t *testing.T, s string) {
		assert.Equal(t, utf8.RuneCountInString(s), RuneCount(s))
	})
}

func BenchmarkBase64JSON(b *testing.B) {
	s := strings.Repeat("\xff\x00\x80a", 1024)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		Base64JSON(s)
	}
}

func BenchmarkUnicode(b *testing.B) {
	s := strings.Repeat("café 日 123456", 256)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for b.Loop() {
		RuneCount(s)
	}
}
