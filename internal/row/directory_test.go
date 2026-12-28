package row

import (
	"fmt"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/require"
)

func TestDirectory(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	records := make(map[string]codec.Record, 2*BlockRows)
	for i := range 2 * BlockRows {
		records[fmt.Sprintf("%05d", i)] = codec.Record{Exists: true, Payload: []byte(`{"n":-9223372036854775808}`), Fields: testFields("n")}
	}
	x := NewIndex(records, defs)
	for range 2 {
		batch := x.Freeze(records, defs)
		require.NoError(t, batch.Build(defs))
		batch.Install(records, &x)
	}
	x.Compact(defs)
	require.Empty(t, x.Packed)
	require.Len(t, x.cold.blocks, 2)
	pages := append([]*column.Block(nil), x.cold.blocks...)
	for _, b := range pages {
		for i := range BlockRows {
			ref := b.RefAt(uint32(i))
			r, ok := x.Lookup(records, ref.ID)
			require.True(t, ok)
			require.Equal(t, ref, *r.Base)
			value, _ := ColumnCell(r.Base, "n", defs["n"])
			require.Equal(t, int64(-1<<63), value.Integer)
		}
		// Leave fewer than half the slots attached. The other block must
		// remain searchable even across probe chains through this block.
		for i := range BlockRows/2 + 1 {
			id := b.RefAt(uint32(i)).ID
			r, ok := x.Lookup(records, id)
			require.True(t, ok)
			x.Change(records, id, r, codec.Record{Exists: true, Payload: []byte(`{"n":1}`), Fields: testFields("n")})
		}
		require.NotContains(t, x.Pages, b)
	}
	require.Zero(t, x.PackedLen())
	require.Empty(t, x.cold.slots)
	require.Len(t, records, 2*BlockRows)
	batch := x.Freeze(records, defs)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &x)
	require.Equal(t, BlockRows, x.PackedLen())
}

func TestDirectoryFallback(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	b := &column.Block{Refs: []column.Ref{{ID: "a"}, {ID: "bb"}}}
	require.True(t, b.SealRows(2))
	require.False(t, compactBlock(b, defs))
	b.Refs[1].ID = "b"
	for i := range b.Refs {
		b.Refs[i].Block = b
	}
	require.True(t, compactBlock(b, defs))
	require.Equal(t, "ab", b.IDs)
	require.Nil(t, b.Scalars)
	require.Len(t, b.Refs, 2)
}

func TestMixedDirectory(t *testing.T) {
	defs := map[string]schema.Definition{"s": {Kind: schema.Text}, "v": {Kind: schema.Real}}
	x := NewIndex(nil, defs)
	for page := range 2 {
		b := &column.Block{Refs: make([]column.Ref, BlockRows)}
		for slot := range b.Refs {
			id := fmt.Sprintf("%d-%04d", page, slot)
			b.Refs[slot] = column.Ref{ID: id, Slot: uint32(slot), Block: b}
			b.Row.Append(uint32(slot), 0, []byte(`{"s":"","v":-1.25}`))
		}
		require.True(t, b.SealRows(BlockRows))
		for i := range BlockRows - page {
			ref := &b.Refs[i]
			x.add(ref.ID, codec.Record{Base: ref, Exists: true})
		}
	}
	x.Compact(defs)
	require.Equal(t, BlockRows, x.cold.count)
	require.Equal(t, 2*BlockRows-1, x.PackedLen())
	require.NotNil(t, x.Location("1-0000").Block.Refs)
	ref := x.Location("0-0000")
	require.Nil(t, ref.Block.Refs)
	require.Nil(t, x.Location("missing").Block)
	require.Zero(t, x.cold.next(len(x.cold.slots)-1))
	for name, want := range map[string]any{"s": "", "v": -1.25, "missing": nil} {
		value, _ := ColumnCell(&ref, name, defs[name])
		require.Equal(t, want, value.Value())
	}
}

func TestBooleanDirectory(t *testing.T) {
	defs := map[string]schema.Definition{"ok": {Kind: schema.Boolean}, "n": {Kind: schema.Integer}}
	records := make(map[string]codec.Record, BlockRows)
	for i := range BlockRows {
		records[fmt.Sprintf("%04d", i)] = codec.Record{Exists: true, Payload: []byte(`{"ok":true,"n":42}`), Fields: testFields("ok", "n")}
	}
	x := NewIndex(records, defs)
	batch := x.Freeze(records, defs)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &x)
	x.Compact(defs)
	require.Empty(t, x.Packed)
	ref := x.Location("0042")
	require.Same(t, batch.Block, ref.Block)
	require.Nil(t, ref.Block.Refs)
	require.True(t, ref.Block.Bools["ok"][1].Contains(ref.Slot))
	n, _ := ColumnCell(&ref, "n", defs["n"])
	require.Equal(t, int64(42), n.Integer)
}
