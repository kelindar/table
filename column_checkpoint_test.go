package table

import (
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/require"
)

func TestColumnFallback(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.store.options.MaxObjectBytes = 8 << 20
	c := diskCheckpoint{Records: tbl.records, MaxClock: tbl.records["row-0000"].Existence}
	legacy, err := codec.Pack(objectCheckpoint, c)
	require.NoError(t, err)
	packed, err := tbl.packCheckpoint(c)
	require.NoError(t, err)
	require.Less(t, len(packed), len(legacy))
	loaded, err := checkpoint.UnpackColumns(packed, tbl.fields, tbl.hash, tbl.maxValueBytes())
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
	_, err = checkpoint.UnpackColumns(packed, tbl.fields, tbl.hash, tbl.maxValueBytes())
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestColumnInput(t *testing.T) {
	tbl := benchmarkReadTable()
	_, err := checkpoint.PackColumns(diskCheckpoint{}, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
	for _, bad := range [][]byte{{1}, []byte(`{"score":false}`), []byte(`{"name":"one","name":"two"}`)} {
		tbl.records["bad"] = recordState{Exists: true, Payload: bad}
		_, err := checkpoint.PackColumns(diskCheckpoint{Records: tbl.records}, tbl.fields)
		require.Error(t, err)
	}
	tbl.initColumns()
	require.Contains(t, tbl.columns.Delta, "bad")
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
	require.Len(t, tbl.columns.Pages, 2)
	before := tbl.records[id]
	otherStamp := stamp{Physical: 3, Actor: "other-column-writer"}
	r.Fields.Advance(scoreField, otherStamp)
	r.Fields.Advance(nameField, otherStamp)
	merged, err := checkpoint.MergeRecord(recordState{Base: before.Base}, r, tbl.fields)
	require.NoError(t, err)
	require.Nil(t, merged.Base)
	row := tbl.row(id, merged.Payload)
	value, ok := row.Get[float64](scoreField)
	require.True(t, ok)
	require.Equal(t, 21.0, value)
	_, err = checkpoint.MergeRecord(recordState{Payload: []byte{1}}, r, tbl.fields)
	require.Error(t, err)
	r.Fields = testFields(map[string]stamp{"absent": {Physical: 4, Actor: "other-column-writer"}})
	_, err = checkpoint.MergeRecord(recordState{}, r, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
}
