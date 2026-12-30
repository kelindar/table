package checkpoint

import (
	"context"
	"io/fs"
	"strconv"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const nameField = "name"

func testStore(t *testing.T, maxValue int) Store {
	t.Helper()
	fields := map[string]string{nameField: "TEXT", "score": "REAL"}
	_, defs, err := schema.Compile(fields)
	require.NoError(t, err)
	return Store{
		Parts:  Parts{Bucket: objects{data: make(map[string][]byte)}, Dir: "checkpoints", Limit: 512},
		Fields: defs, Hash: 1, MaxRowBytes: schema.RowSizeLimit(fields, maxValue), MaxValueBytes: maxValue,
	}
}

func TestCheckpointFrames(t *testing.T) {
	marker := codec.Stamp{Physical: 1, Actor: columnActor}

	reader := testStore(t, 8192)
	rows := map[string]string{"a": `{"name":"value"}`, "b": `{"name":"other"}`, "c": `{"name":"` + strings.Repeat("long", 1024) + `"}`}
	checkpoint := codec.Checkpoint{SchemaHash: 1, MaxClock: marker, Records: make(map[string]codec.Record)}
	for id, row := range rows {
		checkpoint.Records[id] = codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{nameField: marker}, marker), Payload: codec.Compress([]byte(row))}
	}
	require.NoError(t, reader.Validate(checkpoint, row.KeepFrames))
	for id, row := range rows {
		assert.Equal(t, codec.Compress([]byte(row)), checkpoint.Records[id].Payload)
	}
	require.NoError(t, reader.Validate(checkpoint, row.CacheRows))
	assert.Equal(t, []byte(rows["a"]), checkpoint.Records["a"].Payload)
	assert.Equal(t, []byte(rows["b"]), checkpoint.Records["b"].Payload)
	assert.Equal(t, codec.Compress([]byte(rows["c"])), checkpoint.Records["c"].Payload)
	// Raw JSON is an in-memory optimization only.
	assert.ErrorIs(t, reader.Validate(checkpoint, row.KeepFrames), ErrInvalidSegment)
	assert.ErrorIs(t, reader.Validate(checkpoint, row.CacheRows), ErrInvalidSegment)
}

func TestCheckpointPayload(t *testing.T) {
	marker := codec.Stamp{Physical: 1, Actor: columnActor}
	table := testStore(t, 5)
	for _, tc := range []struct {
		name string
		json string
		ok   bool
	}{
		{"valid", `{"name":"value"}`, true},
		{"absent stored value", `{}`, false},
		{"extra field", `{"name":"value","score":1}`, false},
		{"wrong type", `{"name":1}`, false},
		{"value length", `{"name":"longer"}`, false},
		{"duplicate field", `{"name":"one","name":"two"}`, false},
		{"malformed", `{"name":}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpoint := codec.Checkpoint{SchemaHash: 1, MaxClock: marker, Records: map[string]codec.Record{
				"row": {Exists: true, Fields: testFields(map[string]codec.Stamp{nameField: marker}, marker), Payload: codec.Compress([]byte(tc.json))},
			}}
			err := table.Validate(checkpoint, row.KeepFrames)
			if tc.ok {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, ErrInvalidSegment)
			}
		})
	}

	t.Run("empty row", func(t *testing.T) {
		checkpoint := codec.Checkpoint{SchemaHash: 1, MaxClock: marker, Records: map[string]codec.Record{
			"row": {Exists: true, Fields: codec.Fields{Existence: marker}},
		}}
		assert.NoError(t, table.Validate(checkpoint, row.KeepFrames))
	})

	t.Run("failed merge", func(t *testing.T) {
		current := codec.Record{Fields: testFields(map[string]codec.Stamp{nameField: marker}), Payload: codec.Compress([]byte(`{"name":"old"}`))}
		incoming := codec.Record{Fields: testFields(map[string]codec.Stamp{nameField: {Physical: 2, Actor: columnActor}}), Payload: []byte{1, 0}}
		_, err := MergeRecord(current, incoming, nil)
		require.Error(t, err)
		got, _ := current.Get(nameField)
		assert.Equal(t, marker, got)
		raw, err := codec.Decompress(current.Payload, 0)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"old"}`, string(raw))
	})
}

func TestCheckpointCoverageOrder(t *testing.T) {
	const firstSegment, middleSegment, lastSegment = "a.bin", "m.bin", "z.bin"
	table := Store{Hash: 1}
	for _, tc := range []struct {
		name     string
		coverage []string
		valid    bool
	}{
		{"unsorted", []string{lastSegment, firstSegment, middleSegment}, true},
		{"repeated segment", []string{lastSegment, firstSegment, lastSegment}, false},
		{"path", []string{"nested/a.bin"}, false},
		{"suffix", []string{"a.txt"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpoint := codec.Checkpoint{SchemaHash: table.Hash, Coverage: tc.coverage}
			err := table.Validate(checkpoint, row.KeepFrames)
			if !tc.valid {
				assert.ErrorIs(t, err, ErrInvalidSegment)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{firstSegment, middleSegment, lastSegment}, checkpoint.Coverage)
		})
	}
}

func TestShardPublication(t *testing.T) {
	items := testStore(t, 8192)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m := Manifest{Meta: codec.Checkpoint{SchemaHash: items.Hash}}
	assert.ErrorIs(t, items.WriteShard(ctx, &m, 0, nil, false), context.Canceled)
	_, err := items.WriteManifest(ctx, m)
	assert.ErrorIs(t, err, context.Canceled)
	m.Shards = []Shard{{End: ^uint64(0), ID: "piece"}}
	_, err = items.WriteManifest(ctx, m)
	assert.ErrorIs(t, err, context.Canceled)
	records := map[string]codec.Record{"x": {Payload: make([]byte, 513)}, "y": {Payload: make([]byte, 513)}}
	assert.ErrorIs(t, items.WriteShard(t.Context(), &m, ^uint64(0), records, false), store.ErrTooLarge)
	assert.Len(t, m.Shards, 1)
}

func TestOldManifest(t *testing.T) {
	ctx := t.Context()
	items := testStore(t, 8192)
	type legacy struct {
		Meta   codec.Checkpoint
		Shards []Shard
	}
	original := legacy{Meta: codec.Checkpoint{SchemaHash: items.Hash}, Shards: []Shard{{End: ^uint64(0), ID: "range"}}}
	data, err := codec.Pack(ManifestTag, original)
	require.NoError(t, err)
	head := Pointer{ID: "old", Parts: 1}
	require.NoError(t, items.Create(ctx, head.Part(0), data))
	_, err = items.ReadManifest(ctx, head, row.KeepFrames)
	require.Error(t, err)
}

func TestManifestCorruption(t *testing.T) {
	ctx := t.Context()
	items := testStore(t, 8192)
	const end = ^uint64(0)
	for _, tc := range []struct {
		name  string
		hash  uint64
		parts []Shard
	}{
		{"partial range", items.Hash, []Shard{{End: 5, ID: "a"}}},
		{"wrong schema", items.Hash + 1, []Shard{{End: end, ID: "a"}}},
		{"repeated shard", items.Hash, []Shard{{End: 1, ID: "a"}, {End: end, ID: "a"}}},
		{"unordered", items.Hash, []Shard{{End: end, ID: "a"}, {End: end, ID: "b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head, err := items.WriteManifest(ctx, Manifest{Meta: codec.Checkpoint{SchemaHash: tc.hash}, Shards: tc.parts})
			require.NoError(t, err)
			_, err = items.ReadManifest(ctx, head, row.KeepFrames)
			assert.ErrorIs(t, err, ErrInvalidSegment)
		})
	}
	head := Pointer{ID: "partial", Parts: 1}
	_, err := items.ReadManifest(ctx, head, row.KeepFrames)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, items.Create(ctx, head.Part(0), []byte("truncated")))
	assert.ErrorIs(t, items.Create(ctx, head.Part(0), []byte("again")), ErrConflict)
	_, err = items.ReadManifest(ctx, head, row.KeepFrames)
	assert.ErrorContains(t, err, "decode checkpoint manifest")
}

func TestInvalidRecord(t *testing.T) {
	ctx := t.Context()
	items := testStore(t, 8192)
	clock := codec.Stamp{Physical: 1, Actor: "w"}
	for _, tc := range []struct {
		name  string
		clock codec.Stamp
		row   codec.Record
	}{
		{"missing clock", codec.Stamp{}, codec.Record{Fields: codec.Fields{Existence: clock}}},
		{"bad actor", codec.Stamp{Physical: 1}, codec.Record{Fields: codec.Fields{Existence: clock}}},
		{"future row", clock, codec.Record{Fields: codec.Fields{Existence: codec.Stamp{Physical: 2, Actor: clock.Actor}}}},
		{"missing payload", clock, codec.Record{Fields: testFields(map[string]codec.Stamp{nameField: clock}, clock)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := codec.Checkpoint{SchemaHash: items.Hash, MaxClock: tc.clock, Records: map[string]codec.Record{"x": tc.row}}
			head, err := items.WriteManifest(ctx, Manifest{Meta: meta})
			require.NoError(t, err)
			_, err = items.ReadManifest(ctx, head, row.KeepFrames)
			assert.ErrorIs(t, err, ErrInvalidSegment)
			m := Manifest{Meta: meta}
			assert.ErrorIs(t, items.WriteShard(ctx, &m, 0, meta.Records, false), ErrInvalidSegment)
		})
	}
}

func TestShardRoundTrip(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, 8192)
	clock := codec.Stamp{Physical: 1, Actor: columnActor}
	records := make(map[string]codec.Record)
	for i := range 64 {
		records[strconv.Itoa(i)] = codec.Record{Exists: true, Fields: codec.Fields{Existence: clock}}
	}
	m := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash, MaxClock: clock}}
	require.NoError(t, s.WriteShard(ctx, &m, ^uint64(0), records, true))
	require.Greater(t, len(m.Shards), 1)
	head, err := s.WriteManifest(ctx, m)
	require.NoError(t, err)
	loaded, err := s.ReadManifest(ctx, head, row.KeepFrames)
	require.NoError(t, err)
	assert.Equal(t, m.Shards, loaded.Shards)
	count := 0
	for i := range loaded.Shards {
		rows, err := s.ReadShard(ctx, loaded, i, row.KeepFrames)
		require.NoError(t, err)
		count += len(rows)
		for id := range rows {
			assert.Equal(t, i, Index(loaded.Shards, id))
		}
	}
	assert.Equal(t, 64, count)
	loaded.Meta.MaxClock = codec.Stamp{}
	_, err = s.ReadShard(ctx, loaded, 0, row.KeepFrames)
	assert.ErrorIs(t, err, ErrInvalidSegment)
}

func TestInlineManifest(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, 8192)
	clock := codec.Stamp{Physical: 1, Actor: columnActor}
	m := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash, MaxClock: clock}}
	records := map[string]codec.Record{"one": {Exists: true, Fields: codec.Fields{Existence: clock}}}
	require.NoError(t, s.WriteShard(ctx, &m, ^uint64(0), records, true))
	require.Empty(t, m.Shards)
	head, err := s.WriteManifest(ctx, m)
	require.NoError(t, err)
	got, err := s.ReadManifest(ctx, head, row.CacheRows)
	require.NoError(t, err)
	assert.True(t, got.Meta.Records["one"].Exists)
}
