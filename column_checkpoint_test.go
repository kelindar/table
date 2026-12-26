package table

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/require"
)

func TestColumnCorruption(t *testing.T) {
	tbl := &Table{fields: mustFields(Schema{"b": blobType, "doc": jsonType, "s": textType})}
	marker := stamp{Physical: 1, Actor: "column-actor"}
	fresh := func() columnCheckpoint {
		r := recordState{Exists: true, Existence: marker, Fields: map[string]stamp{"b": marker}, Payload: make([]byte, 8)}
		c := diskCheckpoint{MaxClock: marker, Records: map[string]recordState{"id": r}}
		var col column.Values
		col.Append(0, 0, make([]byte, 8))
		return columnCheckpoint{Meta: c, Block: column.Block{Fields: map[string]*column.Values{"b": &col}}}
	}
	p := fresh()
	require.NoError(t, tbl.bindColumns(&p))
	// A binary-only slot has no _row document. Reconstruct it for editing.
	var raw row.Payload
	require.NoError(t, raw.LoadRecord(p.Meta.Records["id"], tbl.fields))
	blob, ok := schema.BinaryField(codec.Lookup(raw.JSON, "b"), tbl.fields["b"], raw.Data)
	require.True(t, ok)
	require.Equal(t, make([]byte, 8), blob)
	for name, damage := range map[string]func(*columnCheckpoint){
		"hash":           func(p *columnCheckpoint) { p.Meta.SchemaHash++ },
		"unknown":        func(p *columnCheckpoint) { p.Block.Fields["x"] = new(column.Values) },
		"size":           func(p *columnCheckpoint) { p.Block.Fields["b"].Data = nil },
		"slot":           func(p *columnCheckpoint) { p.Meta.Records["id"].Payload[0]++ },
		"duplicate":      func(p *columnCheckpoint) { p.Meta.Records["other"] = p.Meta.Records["id"] },
		"record":         func(p *columnCheckpoint) { p.Meta.Records["id"] = recordState{} },
		"clock":          func(p *columnCheckpoint) { p.Meta.Records["id"].Fields["b"] = stamp{} },
		"missing column": func(p *columnCheckpoint) { delete(p.Block.Fields, "b") },
		"extra":          func(p *columnCheckpoint) { delete(p.Meta.Records["id"].Fields, "b") },
		"json":           func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte("{")) },
		"residual":       func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte(`{"doc":1}`)) },
		"scalar column":  func(p *columnCheckpoint) { p.Block.Fields["s"] = new(column.Values) },
		"invalid UTF-8": func(p *columnCheckpoint) {
			p.Meta.Records["id"].Fields["s"] = marker
			p.Block.Row.Append(0, 0, []byte("{\"s\":\"\xff\"}"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			page := fresh()
			damage(&page)
			require.ErrorIs(t, tbl.bindColumns(&page), ErrInvalidSegment)
		})
	}
	for _, raw := range [][]byte{nil, codec.Compress([]byte{0})} {
		data, err := codec.Pack(objectColumns, raw)
		require.NoError(t, err)
		for _, b := range [][]byte{data, data[:len(data)-1]} {
			_, err = tbl.unpackColumns(b)
			require.ErrorIs(t, err, ErrInvalidSegment)
		}
	}
}

func TestColumnFallback(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.store.options.MaxObjectBytes = 8 << 20
	c := diskCheckpoint{Records: tbl.records, MaxClock: tbl.records["row-0000"].Existence}
	legacy, err := codec.Pack(objectCheckpoint, c)
	require.NoError(t, err)
	packed, err := tbl.packCheckpoint(c)
	require.NoError(t, err)
	require.Less(t, len(packed), len(legacy))
	loaded, err := tbl.unpackColumns(packed)
	require.NoError(t, err)
	require.NotNil(t, loaded.Records["row-0000"].Base)

	// Splitting a column shard can leave a small row-encoded range.
	for id := range loaded.Records {
		if id != "row-0000" {
			delete(loaded.Records, id)
		}
	}
	data, err := tbl.packCheckpoint(loaded)
	require.NoError(t, err)
	var restored diskCheckpoint
	require.NoError(t, codec.Unpack(objectCheckpoint, data, &restored))
	require.NoError(t, tbl.validateCheckpoint(restored, cacheRows))
	r := tbl.row("row-0000", restored.Records["row-0000"].Payload)
	name, ok := r.Get[string](nameField)
	require.True(t, ok)
	require.Equal(t, r.ID(), name)

	tbl.hash++
	_, err = tbl.unpackColumns(packed)
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestColumnInput(t *testing.T) {
	tbl := benchmarkReadTable()
	_, err := tbl.fields.packColumns(diskCheckpoint{})
	require.ErrorIs(t, err, ErrInvalidSegment)
	for _, bad := range [][]byte{{1}, []byte(`{"score":false}`), []byte(`{"name":"one","name":"two"}`)} {
		tbl.records["bad"] = recordState{Exists: true, Payload: bad}
		_, err := tbl.fields.packColumns(diskCheckpoint{Records: tbl.records})
		require.Error(t, err)
	}
	tbl.initColumns()
	require.Contains(t, tbl.columns.delta, "bad")
	require.NotEmpty(t, tbl.records["bad"].Payload)
}

func TestColumnMerge(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.initColumns()
	other := benchmarkReadTable()
	other.initColumns()
	const id = "row-0021"
	r := other.records[id]
	delete(tbl.records, id)
	// Start with a separate, valid index that lacks the incoming ID.
	tbl.initColumns()
	require.NoError(t, tbl.mergeCheckpoint(diskCheckpoint{Records: map[string]recordState{id: r}}))
	require.Equal(t, r.Base, tbl.records[id].Base)
	require.Len(t, tbl.columns.pages, 2)
	before := tbl.records[id]
	r.Fields[scoreField] = stamp{Physical: 3, Actor: "other-column-writer"}
	r.Fields[nameField] = r.Fields[scoreField]
	merged, err := checkpoint.MergeRecord(recordState{Base: before.Base}, r, tbl.fields)
	require.NoError(t, err)
	require.Nil(t, merged.Base)
	row := tbl.row(id, merged.Payload)
	value, ok := row.Get[float64](scoreField)
	require.True(t, ok)
	require.Equal(t, 21.0, value)
	_, err = checkpoint.MergeRecord(recordState{Payload: []byte{1}}, r, tbl.fields)
	require.Error(t, err)
	r.Fields = map[string]stamp{"absent": {Physical: 4, Actor: "other-column-writer"}}
	_, err = checkpoint.MergeRecord(recordState{}, r, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestBinaryOffset(t *testing.T) {
	defs := mustFields(Schema{"payload": blobType})
	raw := row.Payload{JSON: []byte(`{"payload":56}`), Data: []byte{0, 0, 0, 0}}
	require.ErrorIs(t, defs.appendColumns(new(column.Block), 0, raw, 1), ErrInvalidSegment)
}
