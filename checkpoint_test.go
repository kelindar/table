package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"sync"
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

func BenchmarkMergeCheckpoint(b *testing.B) {
	const count = 1000
	marker := stamp{Physical: 1, Actor: "actor"}
	payload := codec.Compress([]byte(`{"name":"value","score":1}`))
	records := make(map[string]recordState, count)
	for i := range count {
		records[fmt.Sprintf("row-%06d", i)] = recordState{
			Exists: true, Existence: marker,
			Fields:  map[string]stamp{"name": marker, "score": marker},
			Payload: payload,
		}
	}
	checkpoint := diskCheckpoint{MaxClock: marker, Records: records}
	empty := make([]map[string]recordState, 256)
	for i := range empty {
		empty[i] = make(map[string]recordState)
	}
	var table Table
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		table.records = empty[i%len(empty)]
		if err := table.mergeCheckpoint(checkpoint); err != nil {
			b.Fatal(err)
		}
		if i%len(empty) == len(empty)-1 {
			b.StopTimer()
			for _, records := range empty {
				clear(records)
			}
			b.StartTimer()
		}
	}
}

func TestRefreshCheckpoint(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	options := []Option{WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour)}
	writerStore, err := New("s3://table-test/refresh-checkpoint", options...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writerStore.Close(ctx)) })
	writer, err := writerStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, _ := writeValues(t, writer, ctx, "", map[string]any{"name": "before"})
	require.NoError(t, writerStore.Sync(ctx))
	require.NoError(t, writer.Checkpoint(ctx))
	require.NoError(t, writer.Prune(ctx))
	readerStore, err := New("s3://table-test/refresh-checkpoint", options...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, readerStore.Close(ctx)) })
	reads := &checkpointReads{objectStore: readerStore.storage}
	readerStore.storage = reads
	reader, err := readerStore.Open(ctx, "items", nil)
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
	loaded, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)

	reader.mu.Lock()
	reader.lastUsed.Store(-int64(24 * time.Hour))
	reader.mu.Unlock()
	reader.maintain(ctx)
	require.False(t, reader.isActive())
	before = reads.reads
	loaded, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
	assert.Equal(t, before+1, reads.reads, "reactivation must reload the unchanged checkpoint")
	name, ok = loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)
}

func TestConcurrentMaintenance(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/maintenance", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait())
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

	reader, err := New("s3://table-test/maintenance", WithBucket(bucket))
	require.NoError(t, err)
	reloaded, err := reader.Open(ctx, "items", nil)
	require.NoError(t, err)
	saved, err := reloaded.Read(ctx, row.ID())
	require.NoError(t, err)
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

	merged, err := mergeRecord(current, incoming)
	require.NoError(t, err)
	assert.True(t, merged.Exists)
	assert.Equal(t, newerExistence, merged.Existence)
	assert.Equal(t, newerField, merged.Fields["name"])
	assert.Equal(t, old, merged.Fields["score"])
	row := Row{payload: merged.Payload, schema: Schema{"name": TypeText, "score": TypeNumber}}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "new", name)
	assert.Equal(t, currentPayload, current.Payload)
}

func TestCheckpointAdopt(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "checkpoint"}
	payload := codec.Compress([]byte(`{"name":"saved"}`))
	records := map[string]recordState{
		"row": {
			Exists: true, Existence: marker,
			Fields: map[string]stamp{"name": marker}, Payload: payload,
		},
	}
	table := &Table{records: make(map[string]recordState)}
	require.NoError(t, table.mergeCheckpoint(diskCheckpoint{MaxClock: marker, Records: records}))

	table.records["local"] = recordState{}
	assert.Contains(t, records, "local", "a cold table takes the checkpoint record map")
	assert.Equal(t, payload, table.records["row"].Payload)

	t.Run("nil records", func(t *testing.T) {
		var empty Table
		require.NoError(t, empty.mergeCheckpoint(diskCheckpoint{}))
		assert.NotNil(t, empty.records)
	})
}

func TestCheckpointLocalState(t *testing.T) {
	localName := stamp{Physical: 3, Actor: "local"}
	localScore := stamp{Physical: 1, Actor: "local"}
	checkpointField := stamp{Physical: 2, Actor: "checkpoint"}
	maxClock := checkpointField
	incomingPayload := codec.Compress([]byte(`{"name":"stale","score":2}`))
	localPayload := codec.Compress([]byte(`{"name":"local","score":1}`))
	restoredPayload := codec.Compress([]byte(`{"name":"visible"}`))
	incomingRestoredPayload := codec.Compress([]byte(`{"name":"hidden"}`))
	incomingOnlyPayload := codec.Compress([]byte(`{"name":"new","score":5}`))
	incoming := map[string]recordState{
		"row": {
			Exists: true, Existence: checkpointField,
			Fields: map[string]stamp{"name": checkpointField, "score": checkpointField}, Payload: incomingPayload,
		},
		"restored": {
			Exists: false, Existence: checkpointField,
			Fields: map[string]stamp{"name": checkpointField}, Payload: incomingRestoredPayload,
		},
		"new": {
			Exists: true, Existence: checkpointField,
			Fields: map[string]stamp{"name": checkpointField, "score": checkpointField}, Payload: incomingOnlyPayload,
		},
	}
	payloadSnapshot := slices.Clone(incoming["row"].Payload)
	local := map[string]recordState{
		"row": {
			Exists: false, Existence: localName,
			Fields: map[string]stamp{"name": localName, "score": localScore}, Payload: localPayload,
		},
		"restored": {
			Exists: true, Existence: localName,
			Fields: map[string]stamp{"name": localName}, Payload: restoredPayload,
		},
	}
	table := &Table{records: local}
	require.NoError(t, table.mergeCheckpoint(diskCheckpoint{MaxClock: maxClock, Records: incoming}))

	assert.False(t, table.records["row"].Exists, "a newer recovered delete wins")
	assert.Equal(t, localName, table.records["row"].Existence)
	assert.True(t, table.records["restored"].Exists, "a newer recovered restore wins")
	assert.Equal(t, localName, table.records["restored"].Existence)
	assert.Equal(t, localName, table.records["row"].Fields["name"])
	assert.Equal(t, checkpointField, table.records["row"].Fields["score"])
	assert.Equal(t, payloadSnapshot, incoming["row"].Payload)
	assert.Equal(t, checkpointField, incoming["row"].Fields["name"])
	assert.Equal(t, checkpointField, incoming["row"].Fields["score"])
	assert.Equal(t, incomingOnlyPayload, table.records["new"].Payload)

	row := Row{id: "row", payload: table.records["row"].Payload, schema: Schema{"name": TypeText, "score": TypeNumber}}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "local", name)
	score, ok := row.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 2, score)

	edited := stamp{Physical: 4, Actor: "local"}
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: edited, Field: "name", Value: cell{Type: TypeText, Text: "edited"}}))
	assert.Equal(t, edited, table.records["row"].Fields["name"])
	assert.Equal(t, payloadSnapshot, incoming["row"].Payload)
	assert.Equal(t, checkpointField, incoming["row"].Fields["name"])

	table.records["new"].Fields["name"] = edited
	assert.Equal(t, edited, incoming["new"].Fields["name"], "an unseen row transfers its stamp map")
	table.records["local"] = recordState{}
	assert.NotContains(t, incoming, "local", "an existing table keeps its record map")
}

func TestRowFieldNames(t *testing.T) {
	for _, field := range []string{"plain", "a.b", "a\\b", ":name", "@this", "a|b", "#", "*", "?", "[name]"} {
		t.Run(field, func(t *testing.T) {
			fields := Schema{field: TypeText}
			table := &Table{schema: fields, records: make(map[string]recordState)}
			require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: field, Value: cell{Type: TypeText, Text: "original"}}))
			row := Row{id: "row", payload: table.records["row"].Payload, schema: fields}
			value, ok := row.Get[string](field)
			require.True(t, ok)
			assert.Equal(t, "original", value)
			merged, err := mergeRecord(recordState{}, table.records["row"])
			require.NoError(t, err)
			mergedRow := Row{id: "row", payload: merged.Payload, schema: fields}
			value, ok = mergedRow.Get[string](field)
			assert.True(t, ok)
			assert.Equal(t, "original", value)
		})
	}
}

func TestCheckpointPayload(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "actor"}
	table := &Table{store: &Store{options: options{MaxValueBytes: 5}}, schema: testSchema(), hash: 1, maxRowBytes: rowSizeLimit(testSchema(), 5)}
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
		_, err := mergeRecord(current, incoming)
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

func TestCheckpointReplay(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/checkpoint", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "before", "score": 1})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait())
	receipt = table.Delete(ctx, hidden.ID())
	require.NoError(t, store.Sync(ctx))

	controlStore, err := New("s3://table-test/checkpoint-control", WithBucket(bucket))
	require.NoError(t, err)
	control, err := controlStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	copySegments := func() {
		for _, key := range server.ListObjects("checkpoint/tables/items/segments/") {
			object, ok := server.GetObject(key)
			require.True(t, ok)
			server.PutObject("checkpoint-control"+strings.TrimPrefix(key, "checkpoint"), object.Content)
		}
	}
	copySegments()
	control, err = controlStore.Open(ctx, "items", nil)
	require.NoError(t, err)

	require.NoError(t, table.Checkpoint(ctx))
	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, receipt.Wait())
	receipt = table.Restore(ctx, hidden.ID())
	require.NoError(t, store.Sync(ctx))
	copySegments()
	require.NoError(t, control.Refresh(ctx))

	restoredStore, err := New("s3://table-test/checkpoint", WithBucket(bucket))
	require.NoError(t, err)
	restored, err := restoredStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	assertRecordSnapshots(t, control.records, restored.records, testSchema())
	assert.Equal(t, control.clock.Physical, restored.clock.Physical)
	assert.Equal(t, control.clock.Logical, restored.clock.Logical)
	assert.Len(t, restored.known, len(server.ListObjects("checkpoint/tables/items/segments/")))

	require.NoError(t, restoredStore.Close(ctx))
	require.NoError(t, controlStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointNoPending(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/checkpoint-optimistic", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, receipt.Wait())
	_, optimistic := table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, table.Checkpoint(ctx))

	readerStore, err := New("s3://table-test/checkpoint-optimistic", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	read, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	value, ok := read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 1, value)

	require.NoError(t, store.Sync(ctx))
	require.NoError(t, optimistic.Wait())
	require.NoError(t, reader.Refresh(ctx))
	read, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
	value, ok = read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 2, value)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointPruneCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/checkpoint-prune", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "kept"})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait())
	receipt = table.Delete(ctx, hidden.ID())
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, table.Checkpoint(ctx))
	checkpoint, found, _, err := table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	covered := append([]string(nil), checkpoint.Coverage...)
	coveredSet := make(map[string]struct{}, len(covered))
	for _, name := range covered {
		coveredSet[name] = struct{}{}
	}

	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 9) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Sync(ctx))
	segments := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Len(t, segments, len(covered)+1)
	tail := strings.TrimPrefix(segments[0], "checkpoint-prune/tables/items/segments/")
	for _, key := range segments {
		name := strings.TrimPrefix(key, "checkpoint-prune/tables/items/segments/")
		if _, ok := coveredSet[name]; !ok {
			tail = name
		}
	}
	base := store.storage
	store.storage = &failCheckpointDelete{objectStore: base, deleteBeforeFailure: 1, fail: true}
	assert.ErrorIs(t, table.Prune(ctx), errInjectedCheckpointCrash)
	store.storage = base
	partial := server.ListObjects("checkpoint-prune/tables/items/segments/")
	assert.Greater(t, len(partial), 1)

	readerStore, err := New("s3://table-test/checkpoint-prune", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Len(t, reader.known, len(partial))
	require.NoError(t, table.Prune(ctx))
	remaining := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Equal(t, []string{"checkpoint-prune/tables/items/segments/" + tail}, remaining)

	assert.Len(t, reader.known, len(partial))
	visibleRow, err := reader.Read(ctx, visible.ID())
	require.NoError(t, err)
	score, ok := visibleRow.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 9, score)
	_, err = reader.Read(ctx, hidden.ID())
	assert.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/checkpoint-coverage", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	var ids []string
	for score := range 2 {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Sync(ctx))
	}
	require.NoError(t, table.Checkpoint(ctx))
	checkpoint, found, _, err := table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.Len(t, checkpoint.Coverage, 2)

	base := store.storage
	store.storage = &failCheckpointDelete{objectStore: base, deleteBeforeFailure: 1, fail: true}
	assert.ErrorIs(t, table.Prune(ctx), errInjectedCheckpointCrash)
	store.storage = base
	partial := server.ListObjects("checkpoint-coverage/tables/items/segments/")
	require.Len(t, partial, 1)
	remaining := strings.TrimPrefix(partial[0], "checkpoint-coverage/tables/items/segments/")
	require.NoError(t, table.Checkpoint(ctx))
	checkpoint, found, _, err = table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, []string{remaining}, checkpoint.Coverage)
	require.NoError(t, table.Prune(ctx))
	assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))

	for score := 2; score < 10; score++ {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Sync(ctx))
		require.NoError(t, table.Checkpoint(ctx))
		checkpoint, found, _, err = table.readCheckpointVersion(ctx)
		require.NoError(t, err)
		require.True(t, found)
		assert.Len(t, checkpoint.Coverage, 1)
		require.NoError(t, table.Prune(ctx))
		assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))
	}

	readerStore, err := New("s3://table-test/checkpoint-coverage", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	for _, id := range ids {
		_, err := reader.Read(ctx, id)
		require.NoError(t, err)
	}
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

var errInjectedCheckpointCrash = errors.New("injected checkpoint crash")

type failCheckpointReplace struct {
	objectStore
	fail bool
}

func (s *failCheckpointReplace) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.fail {
		s.fail = false
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Replace(ctx, key, etag, data)
}

type failCheckpointDelete struct {
	objectStore
	deleteBeforeFailure int
	fail                bool
}

func (s *failCheckpointDelete) Delete(ctx context.Context, key string) error {
	switch {
	case s.fail && s.deleteBeforeFailure == 0:
		s.fail = false
		return errInjectedCheckpointCrash
	case s.fail:
		s.deleteBeforeFailure--
	}
	return s.objectStore.Delete(ctx, key)
}

type checkpointReplaceBarrier struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointReplaceBarrier) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
	return s.objectStore.Replace(ctx, key, etag, data)
}

type checkpointListBarrier struct {
	objectStore
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointListBarrier) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	entries, err := s.objectStore.List(ctx, key)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(key, "/segments") {
		s.once.Do(func() {
			close(s.entered)
			select {
			case <-s.release:
			case <-ctx.Done():
			}
		})
	}
	return entries, nil
}

func TestCheckpointPublishCrash(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Checkpoint(ctx))
	pointerBefore, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	oldPointer := append([]byte(nil), pointerBefore.Content...)
	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Sync(ctx))

	base := store.storage
	store.storage = &failCheckpointReplace{objectStore: base, fail: true}
	err = table.Checkpoint(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	store.storage = base
	pointerAfter, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	assert.Equal(t, oldPointer, pointerAfter.Content)

	readerStore, err := New("s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	result, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	score, ok := result.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 2, score)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointConcurrentRebase(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	firstStore, err := New("s3://table-test/checkpoint-race", WithBucket(bucket))
	require.NoError(t, err)
	first, err := firstStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, receipt := writeValues(t, first, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, firstStore.Sync(ctx))
	require.NoError(t, first.Checkpoint(ctx))

	secondStore, err := New("s3://table-test/checkpoint-race", WithBucket(bucket))
	require.NoError(t, err)
	second, err := secondStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	barrier := &checkpointReplaceBarrier{objectStore: firstStore.storage, entered: make(chan struct{}, 2), release: make(chan struct{})}
	firstStore.storage = barrier
	secondStore.storage = barrier
	errs := make(chan error, 2)
	go func() { errs <- first.Checkpoint(ctx) }()
	go func() { errs <- second.Checkpoint(ctx) }()
	for range 2 {
		select {
		case <-barrier.entered:
		case <-time.After(2 * time.Second):
			close(barrier.release)
			t.Fatal("checkpoint builders did not reach conditional publication")
		}
	}
	close(barrier.release)
	assert.NoError(t, <-errs)
	assert.NoError(t, <-errs)
	firstStore.storage = barrier.objectStore
	secondStore.storage = barrier.objectStore
	require.NoError(t, firstStore.Close(ctx))
	require.NoError(t, secondStore.Close(ctx))
}

func TestRefreshPruneRace(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New("s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	require.NoError(t, err)
	writer, err := writerStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New("s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "durable"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Sync(ctx))

	barrier := &checkpointListBarrier{objectStore: readerStore.storage, entered: make(chan struct{}), release: make(chan struct{})}
	readerStore.storage = barrier
	refreshResult := make(chan error, 1)
	go func() { refreshResult <- reader.Refresh(ctx) }()
	select {
	case <-barrier.entered:
	case <-time.After(2 * time.Second):
		close(barrier.release)
		t.Fatal("reader did not enter segment listing")
	}
	require.NoError(t, writer.Checkpoint(ctx))
	require.NoError(t, writer.Prune(ctx))
	close(barrier.release)
	require.NoError(t, <-refreshResult)
	loaded, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "durable", name)

	readerStore.storage = barrier.objectStore
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestRefreshMissingSegment(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New("s3://table-test/refresh-missing", WithBucket(bucket))
	require.NoError(t, err)
	writer, err := writerStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New("s3://table-test/refresh-missing", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	_, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "uncovered"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Sync(ctx))

	barrier := &checkpointListBarrier{objectStore: readerStore.storage, entered: make(chan struct{}), release: make(chan struct{})}
	readerStore.storage = barrier
	refreshResult := make(chan error, 1)
	go func() { refreshResult <- reader.Refresh(ctx) }()
	select {
	case <-barrier.entered:
	case <-time.After(2 * time.Second):
		close(barrier.release)
		t.Fatal("reader did not enter segment listing")
	}
	segments := server.ListObjects("refresh-missing/tables/items/segments/")
	require.Len(t, segments, 1)
	server.DeleteObject(segments[0])
	close(barrier.release)
	assert.ErrorIs(t, <-refreshResult, fs.ErrNotExist)

	readerStore.storage = barrier.objectStore
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}
