package version

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionGroups(t *testing.T) {
	const a, b, c = "a.bin", "b.bin", "c.bin"
	var pins Groups
	for i, names := range [][]string{{a}, {a, b}, {a, c}, {c}, {}} {
		pins = pins.Add(uint64(i+1), checkpoint.Pointer{}, checkpoint.Pointer{}, names)
	}
	require.Len(t, pins, 4)
	require.Equal(t, []string{a, b}, pins[0].Segments)
	require.Equal(t, []string{a, c}, pins[1].Segments)
	require.True(t, pins.Valid(0, 5))
	for name, invalid := range map[string]Groups{
		"no groups":   nil,
		"no pins":     {{}},
		"negative":    {{Pins: []Boundary{{1, -1}}}},
		"overflow":    {{Pins: []Boundary{{1, 1}}}},
		"duplicate":   {{Pins: []Boundary{{1, 0}, {1, 0}}}},
		"inverted":    {{Pins: []Boundary{{2, 0}}}, {Pins: []Boundary{{1, 0}}}},
		"unreachable": {{Pins: []Boundary{{1, 0}}, Segments: []string{a}}},
		"future":      {{Pins: []Boundary{{6, 0}}}},
	} {
		assert.False(t, invalid.Valid(0, 5), name)
	}
}

func TestVersionDirectory(t *testing.T) {
	data := checkpoint.Pointer{ID: "page", Parts: 1}
	for _, test := range []struct {
		name  string
		pages []Page
		valid bool
	}{
		{"no index entries", nil, false},
		{"future", []Page{{3, data}}, false},
		{"overlapping ranges", []Page{{1, data}, {1, data}}, false},
		{"no parts", []Page{{1, checkpoint.Pointer{ID: "no-parts"}}}, false},
		{"unsafe", []Page{{1, checkpoint.Pointer{ID: "../unsafe", Parts: 1}}}, false},
		{"ok", []Page{{1, data}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.valid, Catalog{Pages: test.pages}.Valid(2))
		})
	}
}

func TestVersionPageSize(t *testing.T) {
	head := checkpoint.Pointer{ID: "same-generation"}
	pins := Groups{{Head: head, Pins: make([]Boundary, PageSize), Segments: make([]string, PageSize/8+1)}}
	c := Catalog{Tail: pins}
	assert.True(t, c.Full())
	pins[0].Pins = append(pins[0].Pins, make([]Boundary, 8)...)
	assert.True(t, c.Full())
	pins[0].Segments = nil
	assert.True(t, c.Full())
	c.Pages = make([]Page, PageSize/4)
	assert.False(t, c.Full())
	pins[0].Pins = make([]Boundary, 2*PageSize)
	assert.True(t, c.Full())
}
