package checkpoint

import (
	"context"
	"io/fs"
	"math"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/require"
)

// Hash to slots 0 and 127 in the local directory.
const firstBlockID, lastBlockID = "15", "139"

func blockFixture(t *testing.T) (Store, Manifest, func([]byte)) {
	t.Helper()
	ctx := t.Context()
	s := testStore(t, 8192)
	s.Limit = Target
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(t.TempDir()), "/")}
	conn, err := store.Connect(u.String(), nil, s.Limit, false)
	require.NoError(t, err)
	s.Bucket = conn.Objects
	stamp := codec.Stamp{Physical: 1, Actor: columnActor}
	c := codec.Checkpoint{SchemaHash: 1, MaxClock: stamp, Records: make(map[string]codec.Record)}
	m := Manifest{Meta: c, Shards: []Shard{{ID: "shard", End: math.MaxUint64}}}
	for _, id := range []string{firstBlockID, lastBlockID} {
		c.Records[id] = codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{nameField: stamp}, stamp), Payload: codec.Compress([]byte(`{"name":"value"}`))}
	}
	put := func(b []byte) { t.Helper(); require.NoError(t, conn.Objects.Write(ctx, "checkpoints/shard.bin", b)) }
	return s, m, put
}

func TestBlocks(t *testing.T) {
	s, m, put := blockFixture(t)
	ctx := t.Context()
	c := m.Meta
	data, err := s.splitBlocks(c, 1<<20)
	require.NoError(t, err)
	put(data)
	all, err := s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.NoError(t, err)
	require.Len(t, all, len(c.Records))
	one, err := s.ReadBlock(ctx, m, 0, firstBlockID)
	require.NoError(t, err)
	require.Contains(t, one, firstBlockID)
	require.NotContains(t, one, lastBlockID)
	bad := m
	bad.Meta.MaxClock = codec.Stamp{}
	_, err = s.ReadBlock(ctx, bad, 0, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	// Damage outside the requested frame must not affect a point read.
	data[len(data)-1] ^= 1
	put(data)
	_, err = s.ReadBlock(ctx, m, 0, firstBlockID)
	require.NoError(t, err)
	_, err = s.ReadBlock(ctx, m, 0, lastBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	_, err = s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.ErrorIs(t, err, ErrInvalidSegment)
	put(data[:len(data)-1])
	_, err = s.ReadBlock(ctx, m, 0, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	data[12] ^= 1
	put(data)
	_, err = s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestOldShard(t *testing.T) {
	s, m, put := blockFixture(t)
	ctx := t.Context()
	c := m.Meta
	old, err := PackColumns(c, s.Fields)
	require.NoError(t, err)
	put(old)
	one, err := s.ReadBlock(ctx, m, 0, firstBlockID)
	require.NoError(t, err)
	require.Nil(t, one)
	all, err := s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.NoError(t, err)
	require.Len(t, all, len(c.Records))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = s.ReadBlock(canceled, m, 0, firstBlockID)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBlockLayout(t *testing.T) {
	s, m, put := blockFixture(t)
	c := m.Meta
	for i := range 64 {
		c.Records["item"+strconv.Itoa(i)] = c.Records[firstBlockID]
	}
	b, err := s.packBlocks(c, 1<<20)
	require.NoError(t, err)
	require.Nil(t, b, "scalar-only checkpoints keep their existing format")
	s.Fields["body"] = schema.Definition{Kind: schema.Blob}
	b, err = s.packBlocks(c, 1<<20)
	require.NoError(t, err)
	require.Equal(t, byte(objectBlocks), b[5])
	put(b)
	_, err = s.ReadBlock(t.Context(), m, 0, "unrelated")
	require.NoError(t, err)
	s.Limit = directorySize + 1
	b, err = s.packBlocks(c, 1<<20)
	require.NoError(t, err)
	require.Nil(t, b)
	s.Limit = Target
	// A non-file bucket still publishes one ordinary column object.
	remote := objects{data: make(map[string][]byte)}
	s.Bucket = remote
	head, err := s.writeRows(t.Context(), c, 1<<20)
	require.NoError(t, err)
	require.Len(t, remote.data, 1)
	require.Equal(t, byte(ObjectColumns), remote.data["checkpoints/"+head.ID+".bin"][5])
	block, err := s.ReadBlock(t.Context(), m, 0, firstBlockID)
	require.NoError(t, err)
	require.Nil(t, block)
}

func TestBlockBounds(t *testing.T) {
	s, m, put := blockFixture(t)
	_, err := s.ReadBlock(t.Context(), m, 0, firstBlockID)
	require.ErrorIs(t, err, fs.ErrNotExist)
	b, err := s.splitBlocks(m.Meta, 1<<20)
	require.NoError(t, err)
	put(b)
	var d directory
	require.True(t, d.decode(b[:directorySize], int64(len(b))))
	_, err = s.decodeBlock(b[directorySize:directorySize+d.offset(1)], 1, m, 0)
	require.ErrorIs(t, err, ErrInvalidSegment)
	m.Shards[0].End = 1
	_, err = s.ReadBlock(t.Context(), m, 0, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	d[8], d[9] = 0, 0
	h, err := codec.Pack(objectBlocks, d[:])
	require.NoError(t, err)
	require.False(t, d.decode(h, int64(len(b))))
}
