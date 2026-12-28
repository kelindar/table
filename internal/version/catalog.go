// Package version manages immutable table history metadata without storage I/O.
package version

import (
	"slices"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/identity"
)

// Object tags identify immutable history catalogs, pages and segment lists.
const (
	HistoryTag = 14
	PageTag    = 15
	ChunkTag   = 16
)

// Chunk links immutable batches of segment names for one checkpoint.
// Every pin in a generation includes the entire prefix.
type Chunk struct {
	Previous checkpoint.Pointer
	Segments []string
}

// Generation shares a checkpoint and a growing segment list across pins.
type Generation struct {
	Head     checkpoint.Pointer
	Segments []string
	Pins     []Boundary
	Prefix   checkpoint.Pointer
}

// Boundary identifies the last segment included by a pin, exclusive.
type Boundary struct {
	Number uint64
	End    int
}

// Groups holds the ordered generations of a page.
type Groups []Generation

// Add extends the current generation when the listing is a superset.
func (pins Groups) Add(v uint64, head, prefix checkpoint.Pointer, names []string) Groups {
	last := len(pins) - 1
	if last < 0 || pins[last].Head != head || pins[last].Prefix != prefix || !pins[last].extend(names) {
		pins = append(pins, Generation{Head: head, Prefix: prefix, Segments: names})
	}
	g := &pins[len(pins)-1]
	g.Pins = append(g.Pins, Boundary{v, len(g.Segments)})
	return pins
}

// Listings are sorted by random segment ID, not by publication time.
// A non-superset needs its own group to preserve the exact listing.
func (g *Generation) extend(names []string) bool {
	if len(names) < len(g.Segments) {
		return false
	}
	seen := make(map[string]bool, len(g.Segments))
	for _, name := range g.Segments {
		seen[name] = true
	}
	combined := g.Segments
	for _, name := range names {
		if !seen[name] {
			combined = append(combined, name)
		}
	}
	if len(combined) != len(names) {
		return false
	}
	g.Segments = combined
	return true
}

// Find returns generation and pin indices, or two negative indices.
func (pins Groups) Find(v uint64) (int, int) {
	for i, g := range pins {
		for j, p := range g.Pins {
			if p.Number == v {
				return i, j
			}
		}
	}
	return -1, -1
}

// Remove drops a pin and any suffix only it retained.
func (pins Groups) Remove(v uint64) (Groups, bool) {
	i, j := pins.Find(v)
	if i < 0 {
		return nil, false
	}
	g := &pins[i]
	if len(g.Pins) == 1 {
		return slices.Delete(pins, i, i+1), true
	}
	g.Pins = slices.Delete(g.Pins, j, j+1)
	g.Segments = g.Segments[:g.Pins[len(g.Pins)-1].End]
	return pins, true
}

// Catalog maps version ranges to immutable pages and keeps recent pins inline.
type Catalog struct {
	Pages []Page
	Tail  Groups
}

// Page identifies the upper bound and storage location of a sealed page.
type Page struct {
	Last uint64
	Data checkpoint.Pointer
}

// Valid checks for ordered, nonoverlapping ranges within the published high water mark.
func (c Catalog) Valid(last uint64) bool {
	var prev uint64
	for _, p := range c.Pages {
		if p.Last <= prev || p.Last > last || p.Data.Parts == 0 || !identity.Valid(p.Data.ID) {
			return false
		}
		prev = p.Last
	}
	return len(c.Pages) > 0 && len(c.Tail) == 0 || c.Tail.Valid(prev, last)
}

// Locate returns a page index or len(c.Pages) for the tail.
func (c Catalog) Locate(v uint64) int {
	for i, p := range c.Pages {
		if v <= p.Last {
			return i
		}
	}
	return len(c.Pages)
}

// Valid checks that all pins lie in (prev, last] and reference valid segments.
func (pins Groups) Valid(prev, last uint64) bool {
	for _, g := range pins {
		if !g.valid(prev) {
			return false
		}
		prev = g.Pins[len(g.Pins)-1].Number
	}
	return len(pins) != 0 && prev <= last
}

func (g Generation) valid(prev uint64) bool {
	if !ValidParts(g.Prefix) || g.Head != (checkpoint.Pointer{}) && !identity.Valid(g.Head.ID) {
		return false
	}
	if !ValidNames(g.Segments) {
		return false
	}
	end := 0
	for _, p := range g.Pins {
		if p.Number <= prev || p.End < end {
			return false
		}
		prev, end = p.Number, p.End
	}
	return len(g.Pins) > 0 && end == len(g.Segments)
}

// PageSize is the target pin count for small snapshots.
const PageSize = 256

// Full reports whether the next pin should seal the current tail.
func (c Catalog) Full() bool {
	n, refs := 0, len(c.Tail)
	for _, g := range c.Tail {
		n += len(g.Pins)
		refs += len(g.Segments)
	}
	// A directory entry costs roughly one segment name or eight pin
	// offsets. Balance directory and tail traffic as the history grows.
	return (n >= PageSize || n >= PageSize/2 && refs >= PageSize/2) && refs+n/8 >= len(c.Pages)
}

// ValidNames accepts only safe segment object names.
func ValidNames(names []string) bool {
	for _, name := range names {
		if !identity.Valid(name) || !strings.HasSuffix(name, ".bin") {
			return false
		}
	}
	return true
}

// ValidParts accepts an optional multipart object pointer.
func ValidParts(p checkpoint.Pointer) bool {
	return p == (checkpoint.Pointer{}) || p.Parts > 0 && identity.Valid(p.ID)
}

// ExcludeNames removes covered entries in place from a sorted listing.
func ExcludeNames(names, covered []string) []string {
	return slices.DeleteFunc(names, func(name string) bool {
		for len(covered) > 0 && covered[0] < name {
			covered = covered[1:]
		}
		return len(covered) > 0 && covered[0] == name
	})
}

// Latest returns the tail generation that can share a prefix with head.
func (c Catalog) Latest(head checkpoint.Pointer) Generation {
	if n := len(c.Tail); n != 0 && c.Tail[n-1].Head == head {
		return c.Tail[n-1]
	}
	return Generation{}
}

// Seal records the immutable tail and starts an empty one.
func (c *Catalog) Seal(last uint64, data checkpoint.Pointer) {
	c.Pages = append(c.Pages, Page{Last: last, Data: data})
	c.Tail = nil
}

// Release applies the remaining pins and reports whether a sealed page needs replacement.
func (c *Catalog) Release(i int, pins Groups) (checkpoint.Pointer, bool) {
	if i == len(c.Pages) {
		c.Tail = pins
		return checkpoint.Pointer{}, false
	}
	before := c.Pages[i].Data
	if len(pins) == 0 {
		c.Pages = slices.Delete(c.Pages, i, i+1)
		return before, false
	}
	return before, true
}

// ValidPage checks that the decoded pins fit the directory range.
func (c Catalog) ValidPage(i int, pins Groups) bool {
	var prev uint64
	if i > 0 {
		prev = c.Pages[i-1].Last
	}
	return pins.Valid(prev, c.Pages[i].Last)
}
