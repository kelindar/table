package table

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/require"
)

func TestColumnCorruption(t *testing.T) {
	tbl := &Table{fields: mustFields(Schema{"n": integerType, "doc": jsonType, "s": textType})}
	marker := stamp{Physical: 1, Actor: "column-actor"}
	fresh := func() columnCheckpoint {
		r := recordState{Exists: true, Existence: marker, Fields: map[string]stamp{"n": marker}, Payload: make([]byte, 8)}
		c := diskCheckpoint{MaxClock: marker, Records: map[string]recordState{"id": r}}
		var col column.Values
		col.Append(0, 8, make([]byte, 8))
		return columnCheckpoint{Meta: c, Block: column.Block{Fields: map[string]*column.Values{"n": &col}}}
	}
	p := fresh()
	require.NoError(t, tbl.bindColumns(&p))
	for name, damage := range map[string]func(*columnCheckpoint){
		"hash":           func(p *columnCheckpoint) { p.Meta.SchemaHash++ },
		"unknown":        func(p *columnCheckpoint) { p.Block.Fields["x"] = new(column.Values) },
		"size":           func(p *columnCheckpoint) { p.Block.Fields["n"].Data = nil },
		"slot":           func(p *columnCheckpoint) { p.Meta.Records["id"].Payload[0]++ },
		"duplicate":      func(p *columnCheckpoint) { p.Meta.Records["other"] = p.Meta.Records["id"] },
		"record":         func(p *columnCheckpoint) { p.Meta.Records["id"] = recordState{} },
		"clock":          func(p *columnCheckpoint) { p.Meta.Records["id"].Fields["n"] = stamp{} },
		"missing column": func(p *columnCheckpoint) { delete(p.Block.Fields, "n") },
		"extra":          func(p *columnCheckpoint) { delete(p.Meta.Records["id"].Fields, "n") },
		"json":           func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte("{")) },
		"residual":       func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte(`{"doc":1}`)) },
		"invalid UTF-8": func(p *columnCheckpoint) {
			p.Meta.Records["id"].Fields["s"] = marker
			s := new(column.Values)
			s.Append(0, 0, []byte{0xff})
			p.Block.Fields["s"] = s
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

	// Splitting a column shard can leave a small legacy-sized range.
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
	merged, err := mergeRecord(recordState{Base: before.Base}, r, tbl.fields)
	require.NoError(t, err)
	require.Nil(t, merged.Base)
	row := tbl.row(id, merged.Payload)
	value, ok := row.Get[float64](scoreField)
	require.True(t, ok)
	require.Equal(t, 21.0, value)
	_, err = mergeRecord(recordState{Payload: []byte{1}}, r, tbl.fields)
	require.Error(t, err)
	r.Fields = map[string]stamp{"absent": {Physical: 4, Actor: "other-column-writer"}}
	_, err = mergeRecord(recordState{}, r, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
}
