package persistence_test

import (
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckpointNoPending(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	r := writer.write(t, "", scoreField, 1)
	require.NoError(t, writer.store.Flush(ctx))
	_, pending := writer.Write(ctx, r.ID(), func(edit *table.Row) error { return edit.Set(scoreField, 2) })
	require.NoError(t, writer.publish(ctx))

	reader := openShards(t, server.URL())
	checkScores(ctx, t, reader.Table, map[string]int64{r.ID(): 1})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, pending.Wait())
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader.Table, map[string]int64{r.ID(): 2})
}

func TestCheckpointCoverage(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	scores := make(map[string]int64)
	write := func(score int64) {
		scores[writer.write(t, "", scoreField, score).ID()] = score
		require.NoError(t, writer.store.Flush(ctx))
	}
	write(0)
	write(1)
	require.NoError(t, writer.publish(ctx))
	m, head, err := writer.manifest(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, head.ID)
	require.Len(t, m.Meta.Coverage, 2)

	base := writer.disk.Reader.Objects
	writer.disk.Reader.Objects = &storetest.FailDelete{Objects: base, DeleteBeforeFailure: 1, Fail: true}
	require.ErrorIs(t, writer.compact(ctx), storetest.ErrCheckpointCrash)
	writer.disk.Reader.Objects = base
	remaining, err := writer.disk.SegmentNames(ctx)
	require.NoError(t, err)
	require.Len(t, remaining, 1)
	require.NoError(t, writer.publish(ctx))
	m, head, err = writer.manifest(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, head.ID)
	assert.Equal(t, remaining, m.Meta.Coverage)
	require.NoError(t, writer.prune(ctx))
	dir := writer.disk.Key("segments/")
	assert.Empty(t, server.ListObjects(dir))
	for score := int64(2); score < 10; score++ {
		write(score)
		require.NoError(t, writer.publish(ctx))
		m, head, err = writer.manifest(ctx)
		require.NoError(t, err)
		require.NotEmpty(t, head.ID)
		require.Len(t, m.Meta.Coverage, 1)
		require.NoError(t, writer.prune(ctx))
		assert.Empty(t, server.ListObjects(dir))
	}
	reader := openShards(t, server.URL())
	checkScores(ctx, t, reader.Table, scores)
}
