package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestColumnEdit(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"b": "BLOB", "n": "INTEGER", "ok": "BOOLEAN"})
	require.NoError(t, err)
	block := &column.Block{Fields: make(map[string]*column.Values)}
	block.Row.Append(0, 0, []byte(`{"n":3,"ok":true}`))
	block.IndexBool("ok", 0, 1)
	block.AppendBinary("b", 0, 0, []byte("first"))
	require.True(t, block.SealRows(2))
	require.True(t, block.Fields["b"].Seal(2, 0))
	ref := &column.Ref{Block: block}
	for name, want := range map[string]any{"ok": true, "n": int64(3), "b": []byte("first")} {
		v, _, ok := Lookup(ref, nil, name, defs[name])
		require.True(t, ok)
		assert.Equal(t, want, v.Value())
		missing, _, ok := Lookup(&column.Ref{Block: block, Slot: 1}, nil, name, defs[name])
		assert.True(t, ok)
		assert.Zero(t, missing)
	}
	records := map[string]codec.Record{"id": {Base: ref}}
	m := Mutation{ID: "id", Field: "b", Value: schema.Cell{Type: schema.Blob, Text: "replacement"}}
	require.NoError(t, m.Apply(records, defs, new(codec.Layouts)))
	assert.Nil(t, records["id"].Base)
	original, _ := ColumnCell(ref, "b", defs["b"])
	assert.Equal(t, "first", original.Text)
	var raw Payload
	require.NoError(t, raw.LoadRecord(records["id"], defs))
	updated, _, ok := Lookup(nil, &raw, "b", defs["b"])
	require.True(t, ok)
	assert.Equal(t, m.Value, updated)
}

func TestSparseRecord(t *testing.T) {
	b := &column.Block{Fields: make(map[string]*column.Values)}
	b.AppendBinary("b", 0, 0, []byte("abc"))
	require.True(t, b.Fields["b"].Seal(1, 0))
	var raw Payload
	defs := map[string]schema.Definition{"b": {Kind: schema.Blob}}
	require.NoError(t, raw.LoadRecord(codec.Record{Base: &column.Ref{Block: b}}, defs))
	v, _, ok := Lookup(nil, &raw, "absent", defs["b"])
	assert.True(t, ok)
	assert.Zero(t, v)
	_, _, ok = Lookup(nil, &raw, "b", schema.Definition{Kind: schema.Vector16, Dims: 4, Size: 8})
	assert.False(t, ok)
}
