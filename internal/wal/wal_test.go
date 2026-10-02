package wal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplay(t *testing.T) {
	root := t.TempDir()
	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	payload := []byte("record")
	require.NoError(t, log.Append(payload))
	require.NoError(t, log.Close())
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var records [][]byte
	require.NoError(t, log.Replay(context.Background(), func(payload []byte) error {
		records = append(records, payload)
		return nil
	}))
	assert.Equal(t, [][]byte{payload}, records)
	require.NoError(t, log.Reset())
	require.NoError(t, log.Close())
}
