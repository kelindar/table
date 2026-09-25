package codec

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
