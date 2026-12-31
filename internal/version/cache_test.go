package version

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCache(t *testing.T) {
	var c Cache[int, uint64]
	const id = "items"
	_, slot, load := c.Slot(id, 1, 0)
	require.True(t, load)
	_, wait, load := c.Slot(id, 1, 0)
	require.False(t, load)
	require.Equal(t, slot, wait)
	c.Finish(slot, nil)
	<-wait

	// A failed load frees its slot. An unrelated release advances its membership proof.
	_, slot, load = c.Slot(id, 1, 0)
	require.True(t, load)
	view := new(int)
	c.Finish(slot, view)
	c.Release(id, 2, 1)
	got, _, load := c.Slot(id, 1, 1)
	require.False(t, load)
	require.Same(t, view, got)

	// A gap requires confirmation, but the immutable decoded view is reusable.
	c.Release(id, 3, 3)
	got, slot, load = c.Slot(id, 1, 3)
	require.True(t, load)
	require.Same(t, view, got)
	c.Finish(slot, got)
	c.Confirm(id, Groups{{Pins: []Boundary{{Number: 1}}}}, 4)
	got, _, load = c.Slot(id, 1, 4)
	assert.False(t, load)
	assert.Same(t, view, got)
}

func TestEvictedLoader(t *testing.T) {
	var c Cache[int, uint64]
	_, first, _ := c.Slot("a", 1, 0)
	for i := range c.entries {
		_, done, load := c.Slot("b", uint64(i+1), 0)
		require.True(t, load)
		c.Finish(done, new(int))
	}
	c.Finish(first, new(int))
	<-first
	_, done, load := c.Slot("a", 1, 0)
	require.True(t, load)
	c.Finish(done, nil)
}
