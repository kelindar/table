package table

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRowJSON(t *testing.T) {
	row := Row{schema: map[string]Field{
		"name":  {Type: TypeText},
		"score": {Type: TypeNumber},
	}}
	require.NoError(t, json.Unmarshal([]byte(`{"name":"agent","score":3.5}`), &row))
	data, err := json.Marshal(row)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"agent","score":3.5}`, string(data))

	var name string
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
	assert.ErrorIs(t, json.Unmarshal([]byte(`{"score":"bad"}`), &row), ErrInvalidValue)
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
}

func TestTableWALRecovery(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	options := Options{WALDir: t.TempDir(), FlushInterval: time.Hour}
	writerStore, err := New(bucket, "wal-recovery", options)
	require.NoError(t, err)
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt, err := writer.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "recovered")
	})
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.NoError(t, writer.wal.Close())

	readerStore, err := New(bucket, "wal-recovery", options)
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	recovered, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	name, ok := recovered.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "recovered", name)

	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestWALRollback(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "wal-rollback", Options{WALDir: t.TempDir(), FlushInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, _, err := table.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "original")
	})
	require.NoError(t, err)
	require.NoError(t, table.wal.Close())
	pending := table.pending
	_, receipt, err := table.Write(ctx, row.ID(), func(row *Row) error {
		return row.Set("name", "rejected")
	})
	require.Error(t, err)
	assert.Nil(t, receipt)
	assert.Equal(t, pending, table.pending)
	current, found, err := table.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	name, ok := current.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
}
