package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/require"
)

func TestBuildBlock(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"v": "VECTOR8(2)", "ok": "BOOLEAN", "n": "INTEGER"})
	require.NoError(t, err)
	raw := Payload{JSON: []byte(`{"ok":true,"v":0,"n":2}`), Data: make([]byte, defs["v"].Size)}
	records := map[string]codec.Record{"id": {Payload: raw.Compress(), Fields: testFields("ok", "v", "n")}}
	ids := []string{"empty", "id"}
	block, err := BuildBlock(ids, records, defs)
	require.NoError(t, err)
	require.Equal(t, raw.Data, block.Fields["v"].Data)
	require.Equal(t, `{"ok":true,"n":2}`, string(block.Row.Data))
	records["id"] = codec.Record{Base: &column.Ref{Block: block, Slot: 1}}
	copied, err := BuildBlock(ids, records, defs)
	require.NoError(t, err)
	require.Equal(t, block.Fields, copied.Fields)
	require.Equal(t, block.Row, copied.Row)
	require.False(t, SealBlock(block, 2, nil))
}

func TestInvalidBlock(t *testing.T) {
	defs := map[string]schema.Definition{"b": {Kind: schema.Blob}, "ok": {Kind: schema.Boolean}}
	for _, data := range [][]byte{{1}, []byte(`{"b":56}`), []byte(`{"ok":1}`), []byte(`{"ok":false,"ok":true}`)} {
		_, err := BuildBlock([]string{"id"}, map[string]codec.Record{"id": {Payload: data, Fields: testFields("ok")}}, defs)
		require.Error(t, err)
	}
	_, err := BuildBlock(nil, nil, defs)
	require.ErrorIs(t, err, ErrInvalidSegment)
	data := make([]byte, MaxBlockBytes+1)
	data[0] = '{'
	_, err = BuildBlock([]string{"id"}, map[string]codec.Record{"id": {Payload: data}}, defs)
	require.ErrorIs(t, err, store.ErrTooLarge)
}

func TestBinaryOffset(t *testing.T) {
	defs := map[string]schema.Definition{"payload": {Kind: schema.Blob}}
	raw := Payload{JSON: []byte(`{"payload":56}`), Data: []byte{0, 0, 0, 0}}
	require.ErrorIs(t, raw.appendColumns(new(column.Block), defs, 0, 1, 1), ErrInvalidSegment)
}

func testFields(names ...string) codec.Fields {
	var f codec.Fields
	for _, name := range names {
		f.Advance(name, codec.Stamp{})
	}
	return f
}
