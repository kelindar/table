package codec

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObjectEncoding(t *testing.T) {
	original := "record"
	data, err := Pack(byte(2), original)
	require.NoError(t, err)
	var decoded string
	require.NoError(t, Unpack(byte(2), data, &decoded))
	assert.Equal(t, original, decoded)
	data[len(data)-1] ^= 1
	assert.Error(t, Unpack(byte(2), data, &decoded))
}
