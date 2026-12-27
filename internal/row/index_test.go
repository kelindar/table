package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/require"
)

func TestFrozenEdits(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	old := codec.Record{Exists: true, Payload: []byte(`{"n":1}`), Fields: testFields("n")}
	records := map[string]codec.Record{"edit": old, "delete": old}
	index := NewIndex(records, defs)
	index.Limit = len(records)
	batch := index.Freeze(records, defs)
	edit, deleted := old, old
	edit.Payload = []byte(`{"n":2}`)
	deleted.Exists = false
	index.Change(records, "edit", old, edit)
	index.Change(records, "delete", old, deleted)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &index)
	require.Equal(t, edit, records["edit"])
	require.NotContains(t, records, "delete")
	ref := index.Packed["delete"]
	require.NotNil(t, ref)
	require.False(t, index.Pages[ref.Block].Visible.Contains(ref.Slot))
	require.Equal(t, 1, index.Visible)
}

func TestSparsePage(t *testing.T) {
	var small Index
	records := map[string]codec.Record{}
	for _, id := range []string{"a", "b", "c", "d"} {
		records[id] = codec.Record{Exists: true}
		small.Change(records, id, codec.Record{}, records[id])
	}
	require.Equal(t, 4, small.Visible)
	require.Nil(t, small.Packed)

	defs := map[string]schema.Definition{"v": {Kind: schema.Vector16, Size: 1 << 20}}
	index := NewIndex(records, defs)
	require.Equal(t, 4, index.Limit)
	batch := index.Freeze(records, defs)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &index)
	require.Empty(t, records)
	for _, id := range []string{"a", "b", "c"} {
		before, ok := index.Lookup(records, id)
		require.True(t, ok)
		after := before
		after.Base = nil
		after.Payload = []byte("{}")
		index.Change(records, id, before, after)
		if id == "b" {
			require.Len(t, index.Pages, 1)
		}
	}
	require.Empty(t, index.Pages)
	require.Len(t, records, 4)
	require.Equal(t, 4, index.Visible)
	require.Empty(t, index.Packed)
	before := records["d"]
	require.NotNil(t, before.Base)
	deleted := before
	deleted.Exists = false
	index.Change(records, "d", before, deleted)
	require.Empty(t, index.Pages)
	require.Equal(t, deleted, records["d"])
	require.Equal(t, 3, index.Visible)
}

func TestPackedMerge(t *testing.T) {
	old := codec.Record{Exists: true}
	delta := map[string]codec.Record{"a": old, "b": old}
	index := NewIndex(delta, nil)
	index.Limit = len(delta)
	batch := index.Freeze(delta, nil)
	require.NoError(t, batch.Build(nil))
	batch.Install(delta, &index)

	// Reopen a mix of packed and unsealed records. A newer delete
	// updates visibility without moving the packed payload into the delta.
	a, ok := index.Lookup(delta, "a")
	require.True(t, ok)
	delta = map[string]codec.Record{"a": a, "b": old}
	index = NewIndex(delta, nil)
	require.Len(t, delta, 1)
	b, ok := index.Lookup(delta, "b")
	require.True(t, ok)
	require.Equal(t, old, b)
	gone := a
	gone.Exists = false
	gone.Existence = codec.Stamp{Physical: 2, Actor: "replica"}
	index.Change(delta, "a", a, gone)
	got, ok := index.Lookup(delta, "a")
	require.True(t, ok)
	require.Equal(t, gone, got)
	require.Equal(t, 1, index.Visible)
	require.NotContains(t, delta, "a")
	_, ok = index.Lookup(delta, "missing")
	require.False(t, ok)
}
