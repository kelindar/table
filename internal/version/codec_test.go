package version

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/require"
)

func TestLegacyPages(t *testing.T) {
	// Spell out the old wire layout independently of the production decoder.
	type group struct {
		Head     checkpoint.Pointer
		Segments []string
		Pins     []Boundary
	}
	page := []group{{Segments: []string{firstSegment}, Pins: []Boundary{{1, 1}}}}
	data, err := codec.Pack(13, page)
	require.NoError(t, err)
	groups, err := DecodePage(data)
	require.NoError(t, err)
	require.True(t, groups.Valid(0, 1))
	require.Equal(t, page[0].Segments, groups[0].Segments)
	directory := struct {
		Pages []Page
		Tail  []group
	}{
		[]Page{{1, checkpoint.Pointer{ID: "page", Parts: 1}}},
		[]group{{Pins: []Boundary{{2, 0}}}},
	}
	data, err = codec.Pack(10, directory)
	require.NoError(t, err)
	c, err := DecodeCatalog(data)
	require.NoError(t, err)
	require.True(t, c.Valid(2))
	require.Equal(t, 0, c.Locate(1))
	require.Equal(t, 1, c.Locate(2))
	require.Empty(t, c.Tail[0].Prefix)
	for _, tag := range []byte{9, 10, 13} {
		bad, err := codec.Pack(tag, uint8(1))
		require.NoError(t, err)
		_, err = DecodePage(bad)
		require.Error(t, err)
		_, err = DecodeCatalog(bad)
		require.Error(t, err)
	}
}

func TestLegacyCatalog(t *testing.T) {
	data, err := codec.Pack(9, map[uint64]struct {
		Head     checkpoint.Pointer
		Segments []string
	}{
		3: {Segments: []string{firstSegment, secondSegment}},
		1: {Segments: []string{firstSegment}},
	})
	require.NoError(t, err)
	catalog, err := DecodeCatalog(data)
	require.NoError(t, err)
	require.True(t, catalog.Valid(3))
	require.Len(t, catalog.Tail, 1)
	require.Equal(t, []Boundary{{1, 1}, {3, 2}}, catalog.Tail[0].Pins)
}
