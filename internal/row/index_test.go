package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/require"
)

func TestFrozenEdits(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	old := codec.Record{Exists: true, Payload: []byte(`{"n":1}`), Fields: map[string]codec.Stamp{"n": {}}}
	records := map[string]codec.Record{"edit": old, "delete": old}
	index := NewIndex(records, defs)
	index.Limit = len(records)
	batch := index.Freeze(records, defs)
	edit, deleted := old, old
	edit.Payload = []byte(`{"n":2}`)
	deleted.Exists = false
	records["edit"], records["delete"] = edit, deleted
	index.Change("edit", old, edit)
	index.Change("delete", old, deleted)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &index)
	require.Equal(t, edit, records["edit"])
	require.Contains(t, index.Delta, "edit")
	require.NotContains(t, index.Delta, "delete")
	ref := records["delete"].Base
	require.NotNil(t, ref)
	require.False(t, index.Pages[ref.Block].Visible.Contains(ref.Slot))
	require.Equal(t, 1, index.Visible)
}

func TestSparsePage(t *testing.T) {
	var small Index
	records := map[string]codec.Record{}
	for _, id := range []string{"a", "b", "c", "d"} {
		records[id] = codec.Record{Exists: true}
		small.Change(id, codec.Record{}, records[id])
	}
	require.Equal(t, 4, small.Visible)
	require.Nil(t, small.Delta)

	defs := map[string]schema.Definition{"v": {Kind: schema.Vector16, Size: 1 << 20}}
	index := NewIndex(records, defs)
	require.Equal(t, 4, index.Limit)
	batch := index.Freeze(records, defs)
	require.NoError(t, batch.Build(defs))
	batch.Install(records, &index)
	require.Empty(t, index.Delta)
	for _, id := range []string{"a", "b", "c"} {
		before := records[id]
		after := before
		after.Base = nil
		after.Payload = []byte("{}")
		index.Change(id, before, after)
		records[id] = after
		if id == "b" {
			require.Len(t, index.Pages, 1)
		}
	}
	require.Empty(t, index.Pages)
	require.Len(t, index.Delta, 4)
	require.Equal(t, 4, index.Visible)
	require.NotNil(t, records["d"].Base)
}
