package checkpoint

import (
	"context"
	"crypto/rand"
	"errors"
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

const blockBlob = "BLOB"
const blockField = "data"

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
	s.Paged = true
	ctx := t.Context()
	c := m.Meta
	data, err := s.splitBlocks(c, 1<<20)
	require.NoError(t, err)
	put(data)
	all, err := s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.NoError(t, err)
	require.Len(t, all, len(c.Records))
	one, err := readBlock(ctx, s, m, firstBlockID)
	require.NoError(t, err)
	require.Equal(t, firstBlockID, one.Base.ID)
	bad := m
	bad.Meta.MaxClock = codec.Stamp{}
	_, err = readBlock(ctx, s, bad, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	// Damage outside the requested frame must not affect a point read.
	data[len(data)-1] ^= 1
	put(data)
	_, err = readBlock(ctx, s, m, firstBlockID)
	require.NoError(t, err)
	_, err = readBlock(ctx, s, m, lastBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	_, err = s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.ErrorIs(t, err, ErrInvalidSegment)
	put(data[:len(data)-1])
	_, err = readBlock(ctx, s, m, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	data[12] ^= 1
	put(data)
	_, err = s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestOldShard(t *testing.T) {
	s, m, put := blockFixture(t)
	s.Paged = true
	ctx := t.Context()
	c := m.Meta
	old, err := PackColumns(c, s.Fields)
	require.NoError(t, err)
	put(old)
	one, err := readBlock(ctx, s, m, firstBlockID)
	require.NoError(t, err)
	require.Nil(t, one)
	all, err := s.ReadShard(ctx, m, 0, row.KeepFrames)
	require.NoError(t, err)
	require.Len(t, all, len(c.Records))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = readBlock(canceled, s, m, firstBlockID)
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
	_, err = readBlock(t.Context(), s, m, "unrelated")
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
	block, err := readBlock(t.Context(), s, m, firstBlockID)
	require.NoError(t, err)
	require.Nil(t, block)
}

func TestBlockBounds(t *testing.T) {
	s, m, put := blockFixture(t)
	_, err := readBlock(t.Context(), s, m, firstBlockID)
	require.ErrorIs(t, err, fs.ErrNotExist)
	b, err := s.splitBlocks(m.Meta, 1<<20)
	require.NoError(t, err)
	put(b)
	var d directory
	require.True(t, d.decode(b[:directorySize], int64(len(b))))
	_, err = s.decodeBlock(b[directorySize:directorySize+d.offset(1)], 1, m, 0)
	require.ErrorIs(t, err, ErrInvalidSegment)
	m.Shards[0].End = 1
	_, err = readBlock(t.Context(), s, m, firstBlockID)
	require.ErrorIs(t, err, ErrInvalidSegment)
	d[8], d[9] = 0, 0
	h, err := codec.Pack(objectBlocks, d[:])
	require.NoError(t, err)
	require.False(t, d.decode(h, int64(len(b))))
}

func readBlock(ctx context.Context, s Store, m Manifest, id string) (*codec.Record, error) {
	r := NewReaders(1)
	rec, ok, err := r.ReadBlock(ctx, s, m, 0, id)
	err = errors.Join(err, r.Close())
	if !ok || err != nil {
		return nil, err
	}
	return &rec, nil
}

func TestBinaryPoint(t *testing.T) {
	for _, kind := range []string{blockBlob, "VECTOR32(2)"} {
		t.Run(kind, func(t *testing.T) {
			s, m, put := blockFixture(t)
			_, defs, err := schema.Compile(map[string]string{blockField: kind})
			require.NoError(t, err)
			s.Fields = defs
			values := map[string]string{"15": "abcdefgh", "139": "ijklmnop", "160": "qrstuvwx"}
			if defs[blockField].Kind == schema.Blob {
				values["160"] = strings.Repeat("b", 512)
			}
			for id, value := range values {
				stamp := m.Meta.MaxClock
				var raw row.Payload
				require.NoError(t, raw.Patch(blockField, schema.Cell{Type: defs[blockField].Kind, Text: value}, defs))
				m.Meta.Records[id] = codec.Record{Exists: id != "160", Fields: testFields(map[string]codec.Stamp{blockField: stamp}, stamp), Payload: raw.Compress()}
			}
			data, err := s.splitBlocks(m.Meta, 1<<20)
			require.NoError(t, err)
			put(data)
			readers := NewReaders(1)
			defer func() { require.NoError(t, readers.Close()) }()
			got := make(map[string]codec.Record)
			for id := range values {
				r, handled, err := readers.ReadBlock(t.Context(), s, m, 0, id)
				require.NoError(t, err)
				require.True(t, handled)
				require.Nil(t, r.Base)
				got[id] = r
			}
			for id, r := range got {
				require.Equal(t, m.Meta.Records[id].Exists, r.Exists)
				require.Equal(t, m.Meta.Records[id].Payload, codec.Compress(r.Payload))
				stamp, ok := r.Get(blockField)
				require.True(t, ok)
				require.Equal(t, m.Meta.MaxClock, stamp)
			}
		})
	}
}

func TestBlockReaders(t *testing.T) {
	s, m, put := blockFixture(t)
	data, err := s.splitBlocks(m.Meta, 1<<20)
	require.NoError(t, err)
	put(data)
	readers := NewReaders(1)
	defer func() { require.NoError(t, readers.Close()) }()
	ctx := t.Context()
	for _, id := range []string{"shard", "second", "shard"} {
		if id == "second" {
			require.NoError(t, s.Create(ctx, "second.bin", data))
		}
		m.Shards[0].ID = id
		r, ok, err := readers.ReadBlock(ctx, s, m, 0, firstBlockID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, firstBlockID, r.Base.ID)
	}
	require.NoError(t, readers.Close())
	_, _, err = readers.ReadBlock(ctx, s, m, 0, firstBlockID)
	require.ErrorIs(t, err, fs.ErrClosed)
}

func TestLocalShardSize(t *testing.T) {
	s, m, _ := blockFixture(t)
	_, defs, err := schema.Compile(map[string]string{blockField: blockBlob})
	require.NoError(t, err)
	s.Fields = defs
	s.MaxValueBytes, s.MaxRowBytes = 1<<20, 2<<20
	data := make([]byte, 32<<10)
	rand.Read(data)
	var raw row.Payload
	require.NoError(t, raw.Patch(blockField, schema.Cell{Type: schema.Blob, Text: string(data)}, defs))
	stamp := m.Meta.MaxClock
	record := codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{blockField: stamp}, stamp), Payload: raw.Compress()}
	for _, local := range []bool{true, false} {
		if !local {
			s.Bucket = objects{data: make(map[string][]byte)}
		}
		records := make(map[string]codec.Record)
		for i := range 128 {
			records[strconv.Itoa(i)] = record
		}
		manifest := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash, MaxClock: stamp}}
		require.NoError(t, s.WriteShard(t.Context(), &manifest, math.MaxUint64, records, false))
		if local {
			require.Greater(t, len(manifest.Shards), 1)
		} else {
			require.Len(t, manifest.Shards, 1)
		}
	}
}

func TestReaderBudget(t *testing.T) {
	for _, tc := range []struct {
		budget int64
		files  int
	}{{1, 1}, {16 << 20, 32}, {128 << 20, 256}, {1 << 30, 512}} {
		r := NewReaders(tc.budget)
		require.Len(t, r.files, tc.files)
		require.NoError(t, r.Close())
	}
}
