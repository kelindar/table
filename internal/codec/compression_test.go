package codec

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func BenchmarkCompression(b *testing.B) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"small", `{"score":123}`},
		{"row", `{"name":"row-0512","score":123.5}`},
		{"large", `{"text":"` + strings.Repeat("long row value ", 4096) + `"}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			raw := []byte(tc.raw)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				Compress(raw)
			}
		})
	}
}

func TestCompression(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		original := []byte(`{"name":"agent","score":3.5}`)
		payload := Compress(original)
		decoded, err := Decompress(payload)
		require.NoError(t, err)
		assert.Equal(t, original, decoded)

		decoded[0] = 'x'
		again, err := Decompress(payload)
		require.NoError(t, err)
		assert.Equal(t, original, again)
	})

	t.Run("invalid payload", func(t *testing.T) {
		for _, payload := range [][]byte{nil, {rowPayloadVersion}, {0, 0}, {rowPayloadVersion, 0}} {
			_, err := Decompress(payload)
			assert.Error(t, err)
		}
	})
}
