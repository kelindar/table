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

func TestObjectSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
	}{
		{"empty", ""},
		{"number", 1.25},
		{"slice", []string{"one", "two", "three"}},
		{"map", map[string][]byte{"payload": make([]byte, 256)}},
		{"struct", struct {
			ID     string
			Values map[string]float64
		}{"row", map[string]float64{"score": 42}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Pack(2, tc.value)
			require.NoError(t, err)
			size, err := Size(tc.value)
			require.NoError(t, err)
			assert.Equal(t, int64(len(data)), size)
		})
	}
	t.Run("unsupported", func(t *testing.T) {
		_, err := Size(make(chan int))
		assert.Error(t, err)
	})
}
