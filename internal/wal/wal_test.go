package wal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type replayRecords [][]byte

func (r *replayRecords) Replay(payload []byte) error {
	*r = append(*r, payload)
	return nil
}

func TestReplay(t *testing.T) {
	root := t.TempDir()
	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	payload := []byte("record")
	require.NoError(t, log.Append(payload))
	require.NoError(t, log.Close())
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var records replayRecords
	require.NoError(t, log.Replay(context.Background(), &records))
	assert.Equal(t, replayRecords{payload}, records)
	require.NoError(t, log.Reset())
	require.NoError(t, log.Close())
}
