package version

import (
	"maps"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
)

// Object tags distinguish catalog formats across upgrades.
const (
	oldHistoryTag = 10
	oldPageTag    = 13
	LegacyTag     = 9
	HistoryTag    = 14
	PageTag       = 15
	ChunkTag      = 16
)

// Chunk links immutable batches of segment names for one checkpoint.
// Every pin in a generation includes the entire prefix.
type Chunk struct {
	Previous checkpoint.Pointer
	Segments []string
}

// The first paged format had no links. Existing sealed pages stay in
// their original format until an Unpin replaces them.
type oldGroups []struct {
	Head     checkpoint.Pointer
	Segments []string
	Pins     []Boundary
}

func (old oldGroups) upgrade() Groups {
	groups := make(Groups, len(old))
	for i, g := range old {
		groups[i] = Generation{Head: g.Head, Segments: g.Segments, Pins: g.Pins}
	}
	return groups
}

// DecodeCatalog upgrades legacy snapshot maps and directories in memory.
func DecodeCatalog(data []byte) (Catalog, error) {
	var c Catalog
	switch {
	case codec.Validate(LegacyTag, data) == nil:
		var old map[uint64]struct {
			Head     checkpoint.Pointer
			Segments []string
		}
		if err := codec.Unpack(LegacyTag, data, &old); err != nil {
			return c, err
		}
		for _, v := range slices.Sorted(maps.Keys(old)) {
			p := old[v]
			c.Tail = c.Tail.Add(v, p.Head, checkpoint.Pointer{}, p.Segments)
		}
	case codec.Validate(oldHistoryTag, data) == nil:
		var old struct {
			Pages []Page
			Tail  oldGroups
		}
		if err := codec.Unpack(oldHistoryTag, data, &old); err != nil {
			return c, err
		}
		c.Pages, c.Tail = old.Pages, old.Tail.upgrade()
	default:
		if err := codec.Unpack(HistoryTag, data, &c); err != nil {
			return c, err
		}
	}
	return c, nil
}

// DecodePage accepts both original and chunked generations.
func DecodePage(data []byte) (Groups, error) {
	if codec.Validate(oldPageTag, data) == nil {
		var old oldGroups
		if err := codec.Unpack(oldPageTag, data, &old); err != nil {
			return nil, err
		}
		return old.upgrade(), nil
	}
	var pins Groups
	err := codec.Unpack(PageTag, data, &pins)
	return pins, err
}
