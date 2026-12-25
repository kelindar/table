package heap

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOrdered(t *testing.T) {
	for _, values := range [][]int{nil, {1}, {4, 1}, {3, 1, 4, 2, 1}, {2, 1, 2, 0, 0, 8}} {
		want := slices.Clone(values)
		slices.Sort(want)
		ranks := Ordered(values, func(i, j int) bool { return values[i] < values[j] })
		// Stopping after one hit must preserve all values for a later iteration.
		for first := range ranks {
			assert.Equal(t, want[0], first)
			break
		}
		assert.Equal(t, want, slices.Collect(ranks))
	}
}

func FuzzTop(f *testing.F) {
	f.Add([]byte{1, 2, 9, 3, 9, 8}, uint8(3))
	f.Add([]byte{1, 0, 1, 2}, uint8(1))
	f.Fuzz(func(t *testing.T, data []byte, k uint8) {
		n := min(len(data), int(k))
		if n == 0 {
			return
		}
		want := slices.Clone(data)
		slices.Sort(want)
		top := slices.Clone(data[:n])
		worse := func(i, j int) bool { return top[i] > top[j] }
		Init(top, worse)
		for _, x := range data[n:] {
			if x < top[0] {
				top[0] = x
				Down(top, 0, worse)
			}
		}
		slices.Sort(top)
		assert.Equal(t, want[:n], top)
	})
}
