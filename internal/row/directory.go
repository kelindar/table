package row

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand/v2"
	"strings"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/zeebo/xxh3"
)

// directory indexes the immutable blocks present at open. Each nonzero
// entry holds a one-based block number and a 16-bit slot. New rows use
// Packed, so the probe chains never need resizing or deletion.
type directory struct {
	seed   uint64
	blocks []*column.Block
	slots  []uint32
	count  int
}

func (d *directory) bucket(id string) int {
	hi, _ := bits.Mul64(xxh3.HashStringSeed(id, d.seed), uint64(len(d.slots)))
	return int(hi)
}

func (d *directory) next(i int) int {
	if i+1 == len(d.slots) {
		return 0
	}
	return i + 1
}

func (d *directory) find(id string) column.Ref {
	if d.count == 0 {
		return column.Ref{}
	}
	for i := d.bucket(id); d.slots[i] != 0; i = d.next(i) {
		loc := d.slots[i]
		if b := d.blocks[(loc>>16)-1]; b != nil {
			ref := b.RefAt(loc & 0xffff)
			if ref.ID == id {
				return ref
			}
		}
	}
	return column.Ref{}
}

// Compact packs fixed-width IDs and dense scalar columns before publishing a newly
// loaded view. It never changes a block that readers can already see.
func (x *Index) Compact(defs map[string]schema.Definition) {
	if len(x.Packed) < BlockRows || len(x.Pages) > math.MaxUint16 || x.cold.count != 0 {
		return
	}
	for _, d := range defs {
		if d.Kind != schema.Real && d.Kind != schema.Text && d.Kind != schema.Integer {
			defs = nil
			break
		}
	}
	for b, p := range x.Pages {
		if p.used == b.Len() && compactBlock(b, defs) {
			x.cold.blocks = append(x.cold.blocks, b)
			p.number = len(x.cold.blocks)
			x.cold.count += b.Len()
		}
	}
	if x.cold.count > 0 {
		x.Packed = x.cold.build(x.Packed)
	}
}

// build replaces the old index, keeping a small map for ineligible rows.
func (d *directory) build(packed map[string]*column.Ref) map[string]*column.Ref {
	d.seed = rand.Uint64()
	d.slots = make([]uint32, d.count+d.count/2+1)
	for n, b := range d.blocks {
		for slot, ref := range b.Refs {
			i := d.bucket(ref.ID)
			for d.slots[i] != 0 {
				i = d.next(i)
			}
			d.slots[i] = uint32(n+1)<<16 | uint32(slot)
		}
		b.Refs = nil
	}
	hot := make(map[string]*column.Ref, len(packed)-d.count)
	if len(packed) > d.count {
		for id, ref := range packed {
			if ref.Block.IDs == "" {
				hot[id] = ref
			}
		}
	}
	return hot
}

func compactBlock(b *column.Block, defs map[string]schema.Definition) bool {
	n := b.Len()
	width := len(b.Refs[0].ID)
	for _, ref := range b.Refs {
		if len(ref.ID) != width {
			return false
		}
	}
	var ids strings.Builder
	ids.Grow(n * width)
	for _, ref := range b.Refs {
		ids.WriteString(ref.ID)
	}
	b.IDWidth, b.IDs = width, ids.String()
	if len(defs) == 0 {
		return true
	}
	cols := make(map[string]*column.Values, len(defs))
	for name, d := range defs {
		c := compactColumn(b, name, d)
		if c == nil {
			return true
		}
		cols[name] = c
	}
	b.Row = column.Values{}
	b.Scalars = cols
	return true
}

// Only dense columns can omit validity checks for numbers. Text uses
// the existing variable-width representation, including empty strings.
func compactColumn(b *column.Block, name string, d schema.Definition) *column.Values {
	n := b.Len()
	c := new(column.Values)
	if d.Kind == schema.Text {
		c.Ends = make([]uint32, 0, n)
	} else {
		c.Data = make([]byte, 0, n*8)
	}
	for i := range b.Refs {
		v, _ := ColumnCell(&b.Refs[i], name, d)
		switch {
		case v.Type == 0:
			return nil
		case d.Kind == schema.Text:
			c.Append(uint32(i), 0, []byte(v.Text))
		case d.Kind == schema.Integer:
			c.Data = binary.LittleEndian.AppendUint64(c.Data, uint64(v.Integer))
		default:
			c.Data = binary.LittleEndian.AppendUint64(c.Data, math.Float64bits(v.Number))
		}
	}
	if d.Kind == schema.Text {
		c.Data = bytes.Clone(c.Data)
	}
	return c
}
