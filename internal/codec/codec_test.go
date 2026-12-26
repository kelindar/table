package codec

import (
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObjectEncoding(t *testing.T) {
	original := "record"
	data, err := Pack(byte(2), original)
	require.NoError(t, err)
	assert.Equal(t, "4b54424c090200000007414ea23b1bd16f1a067265636f7264", hex.EncodeToString(data))
	var decoded string
	require.NoError(t, Unpack(byte(2), data, &decoded))
	assert.Equal(t, original, decoded)
	for _, size := range []uint32{0, 6, 8, ^uint32(0)} {
		invalid := append([]byte(nil), data...)
		binary.BigEndian.PutUint32(invalid[6:], size)
		assert.Error(t, Unpack(2, invalid, &decoded))
	}
	data[len(data)-1] ^= 1
	assert.Error(t, Unpack(byte(2), data, &decoded))
}

func TestIncomplete(t *testing.T) {
	data, err := Pack(MutationKind, "record")
	require.NoError(t, err)
	for size := range len(data) {
		assert.True(t, Incomplete(MutationKind, data[:size], uint64(len(data))), "prefix %d", size)
	}
	assert.False(t, Incomplete(MutationKind, data, uint64(len(data))))
	assert.False(t, Incomplete(MutationKind, data[:10], uint64(len(data)+1)))
	assert.False(t, Incomplete(MutationKind, nil, headerSize-1))
	for _, offset := range []int{0, 4, 5, 9} {
		invalid := append([]byte(nil), data...)
		invalid[offset] ^= 1
		assert.False(t, Incomplete(MutationKind, invalid[:len(invalid)-1], uint64(len(data))))
	}
}

func BenchmarkPack(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value any
	}{
		{"scalar", "record"},
		{"small", make([]byte, 256)},
		{"large", make([]byte, 8192)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Pack(2, tc.value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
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

func TestObjectDecodeErrors(t *testing.T) {
	original, err := Pack(2, "segment")
	require.NoError(t, err)

	mutations := map[string]func([]byte){
		"magic":    func(data []byte) { data[0] = 'X' },
		"version":  func(data []byte) { data[4]++ },
		"kind":     func(data []byte) { data[5]++ },
		"length":   func(data []byte) { data[9]++ },
		"checksum": func(data []byte) { data[10]++ },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			data := append([]byte(nil), original...)
			mutate(data)
			assert.Error(t, Unpack(2, data, new(string)))
		})
	}
	assert.Error(t, Unpack(2, original[:5], new(string)))
	assert.Error(t, Unpack(2, append(original, 1), new(string)))

	_, err = Pack(2, func() {})
	assert.Error(t, err)
	assert.Error(t, Unpack(1, original, new(string)))

}
