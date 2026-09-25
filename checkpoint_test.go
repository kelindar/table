package table

import (
	"context"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConcurrentMaintenance(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New(bucket, "maintenance")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, table.Checkpoint(ctx))

	start := make(chan struct{})
	results := make(chan error, 3)
	for _, operation := range []func(context.Context) error{table.Refresh, table.Checkpoint, table.Prune} {
		go func() {
			<-start
			results <- operation(ctx)
		}()
	}
	close(start)
	for range 3 {
		require.NoError(t, <-results)
	}
	require.NoError(t, store.Close(ctx))

	reader, err := New(bucket, "maintenance")
	require.NoError(t, err)
	reloaded, err := reader.Open(ctx, "items")
	require.NoError(t, err)
	saved, found, err := reloaded.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	name, ok := saved.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "saved", name)
	require.NoError(t, reader.Close(ctx))
}

func TestCheckpointMerge(t *testing.T) {
	old := stamp{Physical: 1, Actor: "a"}
	newerExistence := stamp{Physical: 3, Actor: "b"}
	newerField := stamp{Physical: 2, Actor: "c"}
	currentPayload := codec.Compress([]byte(`{"name":"old","score":1}`))
	current := recordState{
		Exists: true, Existence: newerExistence,
		Fields: map[string]stamp{"name": old, "score": old}, Payload: currentPayload,
	}
	incoming := recordState{
		Exists: false, Existence: old,
		Fields: map[string]stamp{"name": newerField}, Payload: codec.Compress([]byte(`{"name":"new"}`)),
	}

	merged, err := mergeRecordState(current, incoming)
	require.NoError(t, err)
	assert.True(t, merged.Exists)
	assert.Equal(t, newerExistence, merged.Existence)
	assert.Equal(t, newerField, merged.Fields["name"])
	assert.Equal(t, old, merged.Fields["score"])
	row := Row{payload: merged.Payload, schema: Schema{"name": {Type: TypeText}, "score": {Type: TypeNumber}}}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "new", name)
	assert.Equal(t, currentPayload, current.Payload)
}

func TestRowFieldNames(t *testing.T) {
	for _, field := range []string{"plain", "a.b", "a\\b", ":name", "@this", "a|b", "#", "*", "?", "[name]"} {
		t.Run(field, func(t *testing.T) {
			fields := Schema{field: {Type: TypeText}}
			table := &Table{fields: fields, records: make(map[string]recordState)}
			require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: field, Value: cell{Type: TypeText, Text: "original"}}))
			row := copyRow("row", table.records["row"], fields)
			value, ok := row.Get[string](field)
			require.True(t, ok)
			assert.Equal(t, "original", value)
			merged, err := mergeRecordState(recordState{}, table.records["row"])
			require.NoError(t, err)
			value, ok = copyRow("row", merged, fields).Get[string](field)
			assert.True(t, ok)
			assert.Equal(t, "original", value)
		})
	}
}

func TestCheckpointPayload(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "actor"}
	table := &Table{store: &Store{}, fields: testSchema(), hash: 1}
	for _, tc := range []struct {
		name string
		json string
		ok   bool
	}{
		{"valid", `{"name":"value"}`, true},
		{"missing field", `{}`, false},
		{"extra field", `{"name":"value","score":1}`, false},
		{"wrong type", `{"name":1}`, false},
		{"duplicate field", `{"name":"one","name":"two"}`, false},
		{"malformed", `{"name":}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpoint := diskCheckpoint{SchemaHash: 1, MaxClock: marker, Records: map[string]recordState{
				"row": {Exists: true, Existence: marker, Fields: map[string]stamp{"name": marker}, Payload: codec.Compress([]byte(tc.json))},
			}}
			err := table.validateCheckpoint(checkpoint)
			if tc.ok {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, ErrInvalidSegment)
			}
		})
	}

	t.Run("empty row", func(t *testing.T) {
		checkpoint := diskCheckpoint{SchemaHash: 1, MaxClock: marker, Records: map[string]recordState{
			"row": {Exists: true, Existence: marker},
		}}
		assert.NoError(t, table.validateCheckpoint(checkpoint))
	})

	t.Run("failed merge", func(t *testing.T) {
		current := recordState{Fields: map[string]stamp{"name": marker}, Payload: codec.Compress([]byte(`{"name":"old"}`))}
		incoming := recordState{Fields: map[string]stamp{"name": {Physical: 2, Actor: "actor"}}, Payload: []byte{1, 0}}
		_, err := mergeRecordState(current, incoming)
		require.Error(t, err)
		assert.Equal(t, marker, current.Fields["name"])
		raw, err := codec.Decompress(current.Payload)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"old"}`, string(raw))
	})
}
