package table

import (
	"context"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type checkpointReads struct {
	objectStore
	reads int
}

func (s *checkpointReads) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") {
		s.reads++
	}
	return s.objectStore.Read(ctx, key)
}

type checkpointListing struct {
	objectStore
	entries []fs.DirEntry
}

func (s checkpointListing) List(context.Context, string) ([]fs.DirEntry, error) {
	return s.entries, nil
}

func TestBuildCoverage(t *testing.T) {
	files := fstest.MapFS{"a.bin": {}, "z.bin": {}, "ignored.txt": {}, "directory/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	entries = append(entries, entries[0])
	slices.Reverse(entries)
	table := &Table{hash: 1, store: &Store{storage: checkpointListing{entries: entries}}}
	checkpoint, err := table.buildCheckpoint(context.Background(), diskCheckpoint{Coverage: []string{"z.bin", "a.bin", "old.bin"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"a.bin", "z.bin"}, checkpoint.Coverage)
	assert.Empty(t, checkpoint.Records)
}

func BenchmarkBuildCheckpoint(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("segments-%d", count), func(b *testing.B) {
			files := make(fstest.MapFS, count)
			coverage := make([]string, 0, count)
			for i := range count {
				name := fmt.Sprintf("s%06d.bin", i)
				files[name] = &fstest.MapFile{}
				coverage = append(coverage, name)
			}
			entries, err := files.ReadDir(".")
			require.NoError(b, err)
			table := &Table{hash: 1, store: &Store{storage: checkpointListing{entries: entries}}}
			previous := diskCheckpoint{Coverage: coverage}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := table.buildCheckpoint(context.Background(), previous); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRefreshCheckpoint(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	options := Options{FlushInterval: time.Hour, RefreshInterval: time.Hour}
	writerStore, err := New(bucket, "refresh-checkpoint", options)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writerStore.Close(ctx)) })
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, _ := writeValues(t, writer, ctx, "", map[string]any{"name": "before"})
	require.NoError(t, writerStore.Sync(ctx))
	require.NoError(t, writer.Checkpoint(ctx))
	require.NoError(t, writer.Prune(ctx))
	readerStore, err := New(bucket, "refresh-checkpoint", options)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, readerStore.Close(ctx)) })
	reads := &checkpointReads{objectStore: readerStore.storage}
	readerStore.storage = reads
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	require.Equal(t, 1, reads.reads)
	require.NoError(t, reader.Refresh(ctx))
	assert.Equal(t, 1, reads.reads, "an unchanged checkpoint should not be loaded again")

	_, _ = writeValues(t, writer, ctx, row.ID(), map[string]any{"name": "after"})
	require.NoError(t, writerStore.Sync(ctx))
	require.NoError(t, writer.Checkpoint(ctx))
	require.NoError(t, writer.Prune(ctx))
	id, found, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.True(t, found)
	key := writer.key("checkpoints/" + id + ".bin")
	object, found := server.GetObject(key)
	require.True(t, found)
	server.PutObject(key, []byte("invalid"))
	before := reads.reads
	assert.Error(t, reader.Refresh(ctx))
	server.PutObject(key, object.Content)
	require.NoError(t, reader.Refresh(ctx))
	assert.Equal(t, before+2, reads.reads, "a failed checkpoint load must be retried")
	loaded, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)

	reader.mu.Lock()
	reader.lastUsed = time.Now().Add(-24 * time.Hour)
	reader.mu.Unlock()
	reader.maintain(ctx)
	require.False(t, reader.isActive())
	before = reads.reads
	loaded, found, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, before+1, reads.reads, "reactivation must reload the unchanged checkpoint")
	name, ok = loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)
}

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
			table := &Table{schema: fields, records: make(map[string]recordState)}
			require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: field, Value: cell{Type: TypeText, Text: "original"}}))
			row := Row{id: "row", payload: table.records["row"].Payload, schema: fields}
			value, ok := row.Get[string](field)
			require.True(t, ok)
			assert.Equal(t, "original", value)
			merged, err := mergeRecordState(recordState{}, table.records["row"])
			require.NoError(t, err)
			value, ok = (Row{id: "row", payload: merged.Payload, schema: fields}).Get[string](field)
			assert.True(t, ok)
			assert.Equal(t, "original", value)
		})
	}
}

func TestCheckpointPayload(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "actor"}
	table := &Table{store: &Store{options: Options{MaxValueBytes: 5}}, schema: testSchema(), hash: 1, maxRowBytes: rowSizeLimit(testSchema(), 5)}
	for _, tc := range []struct {
		name string
		json string
		ok   bool
	}{
		{"valid", `{"name":"value"}`, true},
		{"missing field", `{}`, false},
		{"extra field", `{"name":"value","score":1}`, false},
		{"wrong type", `{"name":1}`, false},
		{"value length", `{"name":"longer"}`, false},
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
		raw, err := codec.Decompress(current.Payload, 0)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"old"}`, string(raw))
	})
}

func TestCheckpointCoverageOrder(t *testing.T) {
	table := &Table{hash: 1}
	for _, tc := range []struct {
		name     string
		coverage []string
		valid    bool
	}{
		{"unsorted", []string{"z.bin", "a.bin", "m.bin"}, true},
		{"duplicate", []string{"z.bin", "a.bin", "z.bin"}, false},
		{"path", []string{"nested/a.bin"}, false},
		{"suffix", []string{"a.txt"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpoint := diskCheckpoint{SchemaHash: table.hash, Coverage: tc.coverage}
			err := table.validateCheckpoint(checkpoint)
			if !tc.valid {
				assert.ErrorIs(t, err, ErrInvalidSegment)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{"a.bin", "m.bin", "z.bin"}, checkpoint.Coverage)
		})
	}
}
