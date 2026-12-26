package table

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDiscovery(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/discovery"
	writer := mustStore(t, location, WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, writer.Close(context.Background())) })
	reader := mustStore(t, location, WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, reader.Close(context.Background())) })
	for _, id := range []string{"z", "a"} {
		mustOpen(ctx, t, writer, id, testSchema())
	}
	for _, key := range []string{"file", "partial/orphan"} {
		require.NoError(t, writer.storage.Write(ctx, writer.key("", key), []byte("ignored")))
	}
	names, err := reader.Tables(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "z"}, names)
	defs, err := reader.Schemas(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]Schema{"a": testSchema(), "z": testSchema()}, defs)
	clear(defs["z"])
	again, err := reader.Schemas(ctx)
	require.NoError(t, err)
	assert.Equal(t, testSchema(), again["z"])

	require.NoError(t, writer.storage.Write(ctx, writer.key("broken", "schema.bin"), []byte("bad")))
	partial, err := reader.Schemas(ctx)
	require.Error(t, err)
	assert.Nil(t, partial)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = reader.Tables(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	require.NoError(t, reader.Close(ctx))
	_, err = reader.Tables(ctx)
	assert.ErrorIs(t, err, ErrClosed)
}
