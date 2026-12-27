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
