package row

import (
	"context"
	"math/bits"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
)

// Snapshot owns visibility masks and the unsealed tail for a stable scan.
type Snapshot struct {
	Pages []Page
	Delta []ViewRow
}

// Page combines an immutable block with its captured visibility.
type Page struct {
	Block   *column.Block
	Visible bitmap.Bitmap
}

// ViewRow holds a reference or payload for one unsealed row.
type ViewRow struct {
	Base    *column.Ref
	ID      string
	Payload []byte
}

// Read returns the row identity and borrowed immutable storage.
func (r *ViewRow) Read() (column.Ref, []byte) {
	if r.Base != nil {
		return *r.Base, r.Payload
	}
	return column.Ref{ID: r.ID}, r.Payload
}

// Capture borrows immutable row data under the caller's read lock.
// A false result indicates a partial view that must not be cached.
func (v *Snapshot) Capture(ctx context.Context, x *Index, records map[string]codec.Record, limit int) bool {
	if len(x.Pages) > 0 && v.capturePages(x, limit) {
		return false
	}
	v.Delta = make([]ViewRow, 0, min(limit, len(records)))
	for id, r := range records {
		if r.Exists {
			v.Delta = append(v.Delta, ViewRow{r.Base, id, r.Payload})
		}
		if len(v.Delta) == limit || ctx.Err() != nil {
			return false
		}
	}
	return true
}

func (v *Snapshot) capturePages(x *Index, limit int) bool {
	v.Pages = make([]Page, 0, min(limit, len(x.Pages)))
	words := make(bitmap.Bitmap, 0, (min(limit, x.PackedLen())+63)/64+cap(v.Pages))
	short := limit <= 64
	for b, p := range x.Pages {
		start := len(words)
		if short {
			for _, mask := range p.Visible {
				words = append(words, mask)
				limit -= bits.OnesCount64(mask)
				if limit <= 0 {
					break
				}
			}
		} else {
			words = append(words, p.Visible...)
		}
		v.Pages = append(v.Pages, Page{b, words[start:]})
		if limit <= 0 {
			return true
		}
	}
	return false
}

// Cursor tracks visible slots and resets Pos for the unsealed tail.
type Cursor struct {
	Page, Pos int
	Mask      uint64
	Filters   []column.Filter
	Vector    string
	Packed    *column.Values
}

func (s *Cursor) candidates(p Page) uint64 {
	mask := p.Visible[s.Pos]
	if s.Vector != "" {
		if s.Pos == 0 {
			s.Packed = p.Block.Fields[s.Vector]
		}
		if s.Packed == nil || s.Pos >= len(s.Packed.Valid) {
			return 0
		}
		mask &= s.Packed.Valid[s.Pos]
	}
	for _, f := range s.Filters {
		masks := p.Block.Bools[f.Name]
		if masks == nil || s.Pos >= len(masks[f.Bit]) {
			return 0
		}
		mask &= masks[f.Bit][s.Pos]
	}
	return mask
}

// LoadMask advances to the next word with a visible slot matching the filters.
func (s *Cursor) LoadMask(pages []Page) bool {
	for s.Page < len(pages) {
		p := pages[s.Page]
		for s.Pos < len(p.Visible) {
			s.Mask = s.candidates(p)
			s.Pos++
			if s.Mask != 0 {
				return true
			}
		}
		s.Page++
		s.Pos, s.Packed = 0, nil
	}
	return false
}

// NextSlot consumes the lowest set bit in a nonempty mask.
func (s *Cursor) NextSlot() uint32 {
	slot := uint32((s.Pos-1)*64 + bits.TrailingZeros64(s.Mask))
	s.Mask &= s.Mask - 1
	return slot
}
