package segment

import (
	"io/fs"
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncode(t *testing.T) {
	s := Segment[int]{Mutations: []int{1, 2}}
	id, data, err := Encode(s, 0, 1024, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, id)
	s.ID = id
	expected, err := s.Encode(0)
	require.NoError(t, err)
	assert.Equal(t, expected, data)
	_, _, err = Encode(s, 0, 1, nil, nil)
	assert.ErrorIs(t, err, store.ErrTooLarge)
	_, _, err = Encode(s, 0, 1, func() (string, error) { return "", fs.ErrInvalid }, nil)
	assert.ErrorIs(t, err, fs.ErrInvalid)
	_, _, err = Encode(s, 0, 1, nil, func(Segment[int]) ([]byte, error) { return nil, fs.ErrPermission })
	assert.ErrorIs(t, err, fs.ErrPermission)
}

func TestBatches(t *testing.T) {
	input := []int{1, 2, 3, 4}
	size := func(v *int) int64 { return int64(*v) }
	out := make([]int, 1, 4)
	batches, err := Batches(out, input, 1024, size, func(items []int, n int64, index int) (int, error) {
		assert.Equal(t, len(items), cap(items))
		if len(items) > 2 {
			return 0, store.ErrTooLarge
		}
		assert.Equal(t, 2*index-1, items[0])
		return int(n), nil
	})
	require.NoError(t, err)
	assert.Equal(t, []int{0, 3, 7}, batches)
	batches, err = Batches(out, input, 1, size, func(_ []int, _ int64, index int) (int, error) {
		if index == 1 {
			return 7, nil
		}
		return 0, fs.ErrPermission
	})
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.Len(t, batches, 1)
	assert.Equal(t, []int{0, 0, 0, 0}, out[:cap(out)])
}
