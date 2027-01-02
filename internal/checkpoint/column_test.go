package checkpoint

import (
	"encoding/hex"
	"strconv"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const columnActor = "column-actor"

func TestPackLimit(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"ok": "BOOLEAN"})
	require.NoError(t, err)
	marker := codec.Stamp{Physical: 1, Actor: columnActor}
	c := codec.Checkpoint{MaxClock: marker, Records: make(map[string]codec.Record)}
	for i := range 32 {
		c.Records[strconv.Itoa(i)] = codec.Record{
			Exists: true, Fields: testFields(map[string]codec.Stamp{"ok": marker}, marker),
			Payload: []byte(`{"ok":true}`),
		}
	}
	packed, err := Pack(c, defs, Target)
	require.NoError(t, err)
	loaded, err := Store{Fields: defs, Hash: 0}.UnpackColumns(packed)
	require.NoError(t, err)

	// A smaller budget must materialize the sealed records for row encoding.
	fallback, err := Pack(loaded, defs, 1)
	require.NoError(t, err)
	var decoded codec.Checkpoint
	require.NoError(t, codec.Unpack(ObjectRows, fallback, &decoded))
	require.Len(t, decoded.Records, len(c.Records))
	for id, record := range decoded.Records {
		assert.Nil(t, record.Base)
		var raw row.Payload
		require.NoError(t, raw.LoadRecord(record, defs))
		assert.JSONEq(t, string(c.Records[id].Payload), string(raw.JSON))
	}
}

func TestColumnCorruption(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"b": "BLOB", "doc": "JSON", "s": "TEXT"})
	require.NoError(t, err)
	marker := codec.Stamp{Physical: 1, Actor: columnActor}
	fresh := func() columnCheckpoint {
		r := codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{"b": marker}, marker), Payload: make([]byte, 8)}
		c := codec.Checkpoint{MaxClock: marker, Records: map[string]codec.Record{"id": r}}
		var col column.Values
		col.Append(0, 0, make([]byte, 8))
		return columnCheckpoint{Meta: c, Block: column.Block{Fields: map[string]*column.Values{"b": &col}}}
	}
	p := fresh()
	require.NoError(t, bindColumns(&p, defs, 0, 0))
	ref := p.Meta.Records["id"].Base
	require.NotSame(t, &p.Block, ref.Block)
	require.Same(t, ref, &ref.Block.Refs[ref.Slot])
	// A binary-only slot has no _row document. Reconstruct it for editing.
	var raw row.Payload
	require.NoError(t, raw.LoadRecord(p.Meta.Records["id"], defs))
	_, span, ok := schema.BorrowCell(codec.Lookup(raw.JSON, "b"), defs["b"], raw.Data)
	require.True(t, ok)
	require.Equal(t, make([]byte, 8), span.Bytes(raw.Data))
	for name, damage := range map[string]func(*columnCheckpoint){
		"hash":      func(p *columnCheckpoint) { p.Meta.SchemaHash++ },
		"unknown":   func(p *columnCheckpoint) { p.Block.Fields["x"] = new(column.Values) },
		"size":      func(p *columnCheckpoint) { p.Block.Fields["b"].Data = nil },
		"slot":      func(p *columnCheckpoint) { p.Meta.Records["id"].Payload[0]++ },
		"duplicate": func(p *columnCheckpoint) { p.Meta.Records["other"] = p.Meta.Records["id"] },
		"record":    func(p *columnCheckpoint) { p.Meta.Records["id"] = codec.Record{} },
		"clock": func(p *columnCheckpoint) {
			r := p.Meta.Records["id"]
			r.Advance("b", codec.Stamp{Physical: 2, Actor: "../bad"})
			p.Meta.Records["id"] = r
		},
		"missing column": func(p *columnCheckpoint) { delete(p.Block.Fields, "b") },
		"extra": func(p *columnCheckpoint) {
			r := p.Meta.Records["id"]
			r.Fields = codec.Fields{Existence: r.Existence}
			p.Meta.Records["id"] = r
		},
		"json":          func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte("{")) },
		"residual":      func(p *columnCheckpoint) { p.Block.Row.Append(0, 0, []byte(`{"doc":1}`)) },
		"scalar column": func(p *columnCheckpoint) { p.Block.Fields["s"] = new(column.Values) },
		"invalid UTF-8": func(p *columnCheckpoint) {
			r := p.Meta.Records["id"]
			r.Advance("s", marker)
			p.Meta.Records["id"] = r
			p.Block.Row.Append(0, 0, []byte("{\"s\":\"\xff\"}"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			page := fresh()
			damage(&page)
			require.ErrorIs(t, bindColumns(&page, defs, 0, 0), ErrInvalidSegment)
		})
	}
	for _, raw := range [][]byte{nil, codec.Compress([]byte{0})} {
		data, err := codec.Pack(ObjectColumns, raw)
		require.NoError(t, err)
		for _, b := range [][]byte{data, data[:len(data)-1]} {
			_, err = Store{Fields: defs, Hash: 0}.UnpackColumns(b)
			require.ErrorIs(t, err, ErrInvalidSegment)
		}
	}
}

func TestColumnWire(t *testing.T) {
	// Column object captured on main before moving the encoder.
	want, err := hex.DecodeString("4b54424c09120000004c9f4a3d2cef33a6484b0128b52ffd0400ed01003403000002000c636f6c756d6e2d6163746f72" +
		"0102006964016f6b08000000000b0000000101010b0b7b226f6b223a747275657d00021004d7e1e83501c7a0efe2")
	require.NoError(t, err)
	_, defs, err := schema.Compile(map[string]string{"ok": "BOOLEAN"})
	require.NoError(t, err)
	marker := codec.Stamp{Physical: 1, Actor: columnActor}
	record := codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{"ok": marker}, marker), Payload: []byte(`{"ok":true}`)}
	c := codec.Checkpoint{MaxClock: marker, Records: map[string]codec.Record{"id": record}}
	got, err := PackColumns(c, defs)
	require.NoError(t, err)
	require.Equal(t, want, got)
	loaded, err := Store{Fields: defs, Hash: 0}.UnpackColumns(want)
	require.NoError(t, err)
	got, err = PackColumns(loaded, defs)
	require.NoError(t, err)
	require.Equal(t, want, got)
	_, err = Store{Fields: defs, Hash: 1}.UnpackColumns(want)
	require.ErrorIs(t, err, ErrInvalidSegment)
	_, err = PackColumns(codec.Checkpoint{}, defs)
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestInlineCoverage(t *testing.T) {
	c := codec.Checkpoint{SchemaHash: 42, Coverage: []string{"second-segment.bin", "first-segment.bin"}, Records: map[string]codec.Record{"id": {}}}
	rows, err := codec.Pack(ObjectRows, c)
	require.NoError(t, err)
	columns, err := PackColumns(c, nil)
	require.NoError(t, err)
	for _, data := range [][]byte{rows, columns} {
		names, err := InlineCoverage(data)
		require.NoError(t, err)
		require.Equal(t, []string{"first-segment.bin", "second-segment.bin"}, names)
		_, err = InlineCoverage(data[:len(data)-1])
		require.Error(t, err)
	}
}
