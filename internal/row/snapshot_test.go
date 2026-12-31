package row

import (
	"context"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/require"
)

func TestSnapshot(t *testing.T) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	r := codec.Record{Exists: true, Fields: testFields("n"), Payload: []byte(`{"n":1}`)}
	records := map[string]codec.Record{"a": r, "b": r}
	x := NewIndex(records, defs)
	x.Limit = 2
	j, async := x.NextSeal(records, defs, false, nil)
	require.False(t, async)
	require.NoError(t, j.Err)
	j.Install(records, &x)
	records["tail"] = r
	var short, full Snapshot
	require.False(t, short.Capture(t.Context(), &x, records, 1))
	require.Empty(t, short.Delta)
	require.True(t, full.Capture(t.Context(), &x, records, 100))
	for _, p := range x.Pages {
		clear(p.Visible)
	}

	var scan Cursor
	var ids []string
	for scan.Mask != 0 || scan.LoadMask(full.Pages) {
		base := full.Pages[scan.Page].Block.RefAt(scan.NextSlot())
		ids = append(ids, base.ID)
	}
	require.Zero(t, scan.Pos)
	require.ElementsMatch(t, []string{"a", "b"}, ids)
	base, payload := full.Delta[scan.Pos].Read()
	require.Equal(t, "tail", base.ID)
	require.Equal(t, r.Payload, payload)
	for _, c := range []Cursor{{Vector: "absent"}, {Filters: []column.Filter{{Name: "absent"}}}} {
		require.False(t, c.LoadMask(full.Pages))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.False(t, new(Snapshot).Capture(ctx, &x, records, 100))
}

func TestFilteredSnapshot(t *testing.T) {
	defs := map[string]schema.Definition{"v": {Kind: schema.Vector8, Size: 2}, "ok": {Kind: schema.Boolean}}
	raw := Payload{JSON: []byte(`{"ok":true,"v":0}`), Data: make([]byte, defs["v"].Size)}
	records := map[string]codec.Record{
		"match": {Exists: true, Payload: raw.Compress(), Fields: testFields("ok", "v")},
		"other": {Exists: true, Payload: []byte(`{"ok":false}`), Fields: testFields("ok")},
	}
	x := NewIndex(records, defs)
	x.Limit = 2
	job, _ := x.NextSeal(records, defs, false, nil)
	require.NoError(t, job.Err)
	job.Install(records, &x)
	var snapshot Snapshot
	require.True(t, snapshot.Capture(t.Context(), &x, records, 3))
	var ref column.Ref

	for _, cursor := range []Cursor{{Vector: "v"}, {Filters: []column.Filter{{Name: "ok", Bit: 1}}}} {
		require.True(t, cursor.LoadMask(snapshot.Pages))
		ref = snapshot.Pages[cursor.Page].Block.RefAt(cursor.NextSlot())
		require.Equal(t, "match", ref.ID)
		require.Zero(t, cursor.Mask)
		require.False(t, cursor.LoadMask(snapshot.Pages))
	}
	tail := ViewRow{Base: &ref}
	got, _ := tail.Read()
	require.Equal(t, ref.ID, got.ID)
}
