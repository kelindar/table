package codec

import (
	"bytes"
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
		decoded, err := Decompress(payload, int64(len(original)))
		require.NoError(t, err)
		assert.Equal(t, original, decoded)

		decoded[0] = 'x'
		again, err := Decompress(payload, int64(len(original)))
		require.NoError(t, err)
		assert.Equal(t, original, again)
	})

	t.Run("invalid payload", func(t *testing.T) {
		for _, payload := range [][]byte{nil, {rowPayloadVersion}, {0, 0}, {rowPayloadVersion, 0}} {
			_, err := Decompress(payload, 1024)
			assert.Error(t, err)
		}
	})
	t.Run("bounded decode", func(t *testing.T) {
		for _, size := range []int{25, 255, 256, 4096} {
			raw := []byte(strings.Repeat("x", size))
			payload := Compress(raw)
			decoded, err := Decompress(payload, int64(size))
			require.NoError(t, err)
			assert.Equal(t, raw, decoded)
			_, err = Decompress(payload, int64(size-1))
			assert.ErrorIs(t, err, ErrTooLarge)
		}
	})
	t.Run("additional frame", func(t *testing.T) {
		payload := Compress([]byte(strings.Repeat("x", 512)))
		payload = append(payload, payload[1:]...)
		_, err := Decompress(payload, 512)
		assert.ErrorIs(t, err, ErrTooLarge)
	})
	t.Run("small frames", func(t *testing.T) {
		// Exercise size-less frames with raw, repeated, and less compressible blocks.
		for size := 1; size <= 256; size++ {
			sequence := make([]byte, size)
			for i := range sequence {
				sequence[i] = byte(i)
			}
			for _, raw := range [][]byte{sequence, bytes.Repeat([]byte("x"), size)} {
				decoded, err := Decompress(Compress(raw), int64(len(raw)))
				require.NoError(t, err, "size %d", size)
				assert.Equal(t, raw, decoded)
			}
		}
	})
}

func TestRowFraming(t *testing.T) {
	doc := []byte(`{"name":"` + strings.Repeat("x", 256) + `","v":0}`)
	for _, data := range [][]byte{nil, {0, 1, 2, 255}} {
		raw := JoinRow(doc, data)
		if data == nil {
			assert.Equal(t, doc, raw)
		}
		got, tail, ok := SplitRow(raw)
		require.True(t, ok)
		assert.Equal(t, doc, got)
		assert.Equal(t, data, tail)
		if len(data) > 0 {
			assert.Equal(t, len(got), cap(got))
		}
	}
	for _, bad := range [][]byte{nil, {3}, {2, 128}, {2, 0}, {2, 5, '{'}, {2, 1, 'x', 0}} {
		_, _, ok := SplitRow(bad)
		assert.False(t, ok)
	}
}

func TestDecompressInto(t *testing.T) {
	dst := make([]byte, 0, 1024)
	for _, size := range []int{512, 3, 900, 2000} {
		raw := bytes.Repeat([]byte("z"), size)
		frame := Compress(raw)
		_, err := DecompressInto(dst, frame, int64(size-1))
		require.ErrorIs(t, err, ErrTooLarge)
		got, err := DecompressInto(dst, frame, int64(size))
		require.NoError(t, err)
		assert.Equal(t, raw, got)
		if size <= cap(dst) {
			assert.Same(t, &dst[:1][0], &got[0])
			assert.Equal(t, cap(dst), cap(got))
		}
		dst = got
	}
}
