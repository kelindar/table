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
	"testing/synctest"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests can pause between publishing a checkpoint and deleting the segments
// it covers. Production performs both steps automatically.
func (t *Table) writeCheckpoint(ctx context.Context) error {
	return t.runActive(ctx, func(ctx context.Context) error {
		_, err := t.checkpointObjects(ctx)
		return err
	})
}

func (t *Table) prune(ctx context.Context) error {
	return t.runActive(ctx, func(ctx context.Context) error {
		m, found, err := t.readCheckpointVersion(ctx)
		if err != nil || !found {
			return err
		}
		names, err := t.segmentNames(ctx)
		if err != nil {
			return err
		}
		covered := slices.DeleteFunc(names, func(name string) bool {
			_, ok := slices.BinarySearch(m.Meta.Coverage, name)
			return !ok
		})
		return t.pruneObjects(ctx, covered)
	})
}

func (t *Table) readCheckpointVersion(ctx context.Context) (checkpoint.Manifest, bool, error) {
	root, _, err := t.readRoot(ctx)
	if err != nil || root.Head.ID == "" {
		return checkpoint.Manifest{}, false, err
	}
	m, err := t.readCurrent(ctx, root, keepFrames)
	if err != nil {
		return checkpoint.Manifest{}, false, err
	}
	plan := compaction{names: m.Meta.Coverage}
	err = t.retain(ctx, &plan, root, m)
	m.Meta.Coverage = plan.prunable()
	return m, true, err
}

// Simulate a peer replacing the pointer and collecting its previous
// checkpoint before each read of the referenced object.
type movingCheckpoint struct {
	objectStore
	schema  []byte
	version int
}

func (s *movingCheckpoint) Read(_ context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "/schema.bin") {
		return s.schema, nil
	}
	return nil, fs.ErrNotExist
}

func (*movingCheckpoint) List(context.Context, string) ([]fs.DirEntry, error) {
	return nil, nil
}

func (s *movingCheckpoint) ReadVersion(context.Context, string) ([]byte, string, error) {
	s.version++
	id := fmt.Sprint(s.version)
	data, err := codec.Pack(objectLiveRoot, tableRoot{
		Head: checkpoint.Pointer{ID: id}, Last: 1, Index: checkpoint.Pointer{ID: "index" + id, Parts: 1},
	})
	return data, id, err
}

func TestCheckpointContention(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/contention", WithBucket(bucket), WithRefreshInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := writeValues(t, items, ctx, "", nil)
	require.NoError(t, receipt.Wait())

	original := store.storage
	schema, err := original.Read(ctx, items.key("schema.bin"))
	require.NoError(t, err)
	store.storage = &movingCheckpoint{schema: schema}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := items.checkpointObjects(t.Context())
		require.ErrorIs(t, err, errCheckpointConflict)
		assert.Positive(t, time.Since(start))
		// A continuously changing root must yield to cancellation between reads.
		for _, publish := range []bool{false, true} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			if publish {
				_, err = items.changeVersion(ctx, 0)
			} else {
				_, err = items.checkpointObjects(ctx)
			}
			cancel()
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
	})
	store.storage = original
	const path = "contention/tables/items/segments/"
	require.NotEmpty(t, server.ListObjects(path))
	require.NoError(t, store.Close(ctx))
	assert.Empty(t, server.ListObjects(path))
}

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
	err     error
}

func (s checkpointListing) List(context.Context, string) ([]fs.DirEntry, error) {
	return s.entries, s.err
}

func TestBuildCoverage(t *testing.T) {
	files := fstest.MapFS{"a.bin": {}, "z.bin": {}, "ignored.txt": {}, "directory/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	entries = append(entries, entries[0])
	slices.Reverse(entries)
	table := &Table{hash: 1, store: &Store{storage: checkpointListing{entries: entries}}}
	checkpoint, err := table.segmentNames(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"a.bin", "z.bin"}, checkpoint)
}

func BenchmarkSegmentNames(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("segments-%d", count), func(b *testing.B) {
			files := make(fstest.MapFS, count)
			for i := range count {
				name := fmt.Sprintf("s%06d.bin", i)
				files[name] = &fstest.MapFile{}
			}
			entries, err := files.ReadDir(".")
			require.NoError(b, err)
			table := &Table{hash: 1, store: &Store{storage: checkpointListing{entries: entries}}}

			b.ReportAllocs()
			for b.Loop() {
				if _, err := table.segmentNames(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCheckpoint includes object storage I/O for 1,000 durable rows.
func BenchmarkCheckpoint(b *testing.B) {
	_, bucket := testBucket(b)
	ctx := b.Context()
	store, err := New("s3://table-test/checkpoint-bench", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(b, err)
	defer func() { require.NoError(b, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(b, err)
	for i := range 1000 {
		row, receipt := items.Insert(ctx, func(r *Row) error {
			if err := r.Set("name", fmt.Sprintf("row-%d", i)); err != nil {
				return err
			}
			return r.Set("score", i)
		})
		if row.ID() == "" {
			b.Fatal(receipt.Wait())
		}
	}
	require.NoError(b, store.Flush(ctx))
	b.ReportAllocs()
	for b.Loop() {
		if err := items.writeCheckpoint(ctx); err != nil {
			b.Fatal(err)
		}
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
	writerStore := mustStore(t, "s3://table-test/refresh-checkpoint", options...)
	t.Cleanup(func() { require.NoError(t, writerStore.Close(ctx)) })
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, _ := writeValues(t, writer, ctx, "", map[string]any{"name": "before"})
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	readerStore := mustStore(t, "s3://table-test/refresh-checkpoint", options...)
	t.Cleanup(func() { require.NoError(t, readerStore.Close(ctx)) })
	reads := &checkpointReads{objectStore: readerStore.storage}
	readerStore.storage = reads
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	snapshot := mustRead(ctx, t, reader, row.ID())
	assert.JSONEq(t, `{"name":"before"}`, string(snapshot.payload))
	require.Equal(t, 1, reads.reads)
	require.NoError(t, reader.Refresh(ctx))
	assert.Equal(t, 1, reads.reads, "an unchanged checkpoint should not be loaded again")

	_, _ = writeValues(t, writer, ctx, row.ID(), map[string]any{"name": "after"})
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	head, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, head.ID)
	key := writer.key("checkpoints/" + head.ID + ".bin")
	object, found := server.GetObject(key)
	require.True(t, found)
	// The in-memory shortcut must never change the durable wire format.
	var disk diskCheckpoint
	require.NoError(t, codec.Unpack(objectCheckpoint, object.Content, &disk))
	raw, err := codec.Decompress(disk.Records[row.ID()].Payload, reader.maxRowBytes)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"after"}`, string(raw))
	server.PutObject(key, []byte("invalid"))
	before := reads.reads
	assert.Error(t, reader.Refresh(ctx))
	server.PutObject(key, object.Content)
	require.NoError(t, reader.Refresh(ctx))
	assert.Equal(t, before+2, reads.reads, "a failed checkpoint load must be retried")
	loaded := mustRead(ctx, t, reader, row.ID())
	assert.JSONEq(t, `{"name":"before"}`, string(snapshot.payload))
	assert.JSONEq(t, `{"name":"after"}`, string(loaded.payload))
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)

	hibernateTable(ctx, t, reader)
	before = reads.reads
	loaded = mustRead(ctx, t, reader, row.ID())
	assert.Equal(t, before+1, reads.reads, "reactivation must reload the unchanged checkpoint")
	name, ok = loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "after", name)
}

func TestConcurrentMaintenance(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/maintenance", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.writeCheckpoint(ctx))

	start := make(chan struct{})
	results := make(chan error, 3)
	for _, operation := range []func(context.Context) error{table.Refresh, table.writeCheckpoint, table.prune} {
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

	reader := mustStore(t, "s3://table-test/maintenance", WithBucket(bucket))
	reloaded := mustOpen(ctx, t, reader, "items", nil)
	saved := mustRead(ctx, t, reloaded, row.ID())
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

	merged, err := mergeRecord(current, incoming, nil)
	require.NoError(t, err)
	assert.True(t, merged.Exists)
	assert.Equal(t, newerExistence, merged.Existence)
	assert.Equal(t, newerField, merged.Fields["name"])
	assert.Equal(t, old, merged.Fields["score"])
	row := Row{payload: merged.Payload, schema: mustFields(Schema{"name": "TEXT", "score": "REAL"})}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "new", name)
	assert.Equal(t, currentPayload, current.Payload)
}

func TestMergeLiterals(t *testing.T) {
	const category = "kind"
	old := stamp{Physical: 1, Actor: "w"}
	next := stamp{Physical: 2, Actor: "w"}
	doc := []byte(`{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":1}`)
	incoming := recordState{Payload: doc, Fields: map[string]stamp{"a.b": next, "f": next, "caption": next, category: next}}
	current := recordState{Payload: []byte(`{"kind":0}`), Fields: map[string]stamp{category: old}}
	defs := fields{
		"a.b": {Kind: column.Integer}, "f": {Kind: column.Boolean}, "caption": {Kind: column.Text},
		category: {Kind: column.Dictionary, Labels: []string{"one", "two"}},
	}
	merged, err := mergeRecord(current, incoming, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	n, ok := row.Get[int64]("a.b")
	require.True(t, ok)
	assert.Equal(t, int64(9007199254740993), n)
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":"two"}`, string(raw))
	assert.Equal(t, `{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":1}`, string(doc))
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

	row := Row{id: "row", payload: table.records["row"].Payload, schema: mustFields(Schema{"name": "TEXT", "score": "REAL"})}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "local", name)
	score, ok := row.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 2, score)

	edited := stamp{Physical: 4, Actor: "local"}
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: edited, Field: nameField, Value: cell{Type: column.Text, Text: "edited"}}))
	assert.Equal(t, edited, table.records["row"].Fields["name"])
	assert.Equal(t, payloadSnapshot, incoming["row"].Payload)
	assert.Equal(t, checkpointField, incoming["row"].Fields["name"])

	table.records["new"].Fields["name"] = edited
	assert.Equal(t, edited, incoming["new"].Fields["name"], "an unseen row transfers its stamp map")
	table.records["local"] = recordState{}
	assert.NotContains(t, incoming, "local", "an existing table keeps its record map")
}

func TestRowFieldNames(t *testing.T) {
	const original = "original"
	for _, field := range []string{"plain", "a.b", "a\\b", ":name", "@this", "a|b", "#", "*", "?", "[name]"} {
		t.Run(field, func(t *testing.T) {
			fields := mustFields(Schema{field: "TEXT"})
			table := &Table{fields: fields, records: make(map[string]recordState)}
			require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: field, Value: cell{Type: column.Text, Text: original}}))
			row := Row{id: "row", payload: table.records["row"].Payload, schema: fields}
			value, ok := row.Get[string](field)
			require.True(t, ok)
			assert.Equal(t, original, value)
			merged, err := mergeRecord(recordState{}, table.records["row"], table.fields)
			require.NoError(t, err)
			mergedRow := Row{id: "row", payload: merged.Payload, schema: fields}
			value, ok = mergedRow.Get[string](field)
			assert.True(t, ok)
			assert.Equal(t, original, value)
		})
	}
}

func TestCheckpointFrames(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "actor"}
	schema := testSchema()
	reader := &Table{store: &Store{options: options{MaxValueBytes: 8192}}, fields: mustFields(schema), hash: 1, maxRowBytes: column.RowSizeLimit(schema, 8192)}
	rows := map[string]string{"a": `{"name":"value"}`, "b": `{"name":"other"}`, "c": `{"name":"` + strings.Repeat("long", 1024) + `"}`}
	checkpoint := diskCheckpoint{SchemaHash: 1, MaxClock: marker, Records: make(map[string]recordState)}
	for id, row := range rows {
		checkpoint.Records[id] = recordState{Exists: true, Existence: marker, Fields: map[string]stamp{"name": marker}, Payload: codec.Compress([]byte(row))}
	}
	require.NoError(t, reader.validateCheckpoint(checkpoint, keepFrames))
	for id, row := range rows {
		assert.Equal(t, codec.Compress([]byte(row)), checkpoint.Records[id].Payload)
	}
	require.NoError(t, reader.validateCheckpoint(checkpoint, cacheRows))
	assert.Equal(t, []byte(rows["a"]), checkpoint.Records["a"].Payload)
	assert.Equal(t, []byte(rows["b"]), checkpoint.Records["b"].Payload)
	assert.Equal(t, codec.Compress([]byte(rows["c"])), checkpoint.Records["c"].Payload)
	// Raw JSON is an in-memory optimization only.
	assert.ErrorIs(t, reader.validateCheckpoint(checkpoint, keepFrames), ErrInvalidSegment)
	assert.ErrorIs(t, reader.validateCheckpoint(checkpoint, cacheRows), ErrInvalidSegment)
}

func TestCheckpointPayload(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "actor"}
	table := &Table{store: &Store{options: options{MaxValueBytes: 5}}, fields: mustFields(testSchema()), hash: 1, maxRowBytes: column.RowSizeLimit(testSchema(), 5)}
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
			err := table.validateCheckpoint(checkpoint, keepFrames)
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
		assert.NoError(t, table.validateCheckpoint(checkpoint, keepFrames))
	})

	t.Run("failed merge", func(t *testing.T) {
		current := recordState{Fields: map[string]stamp{"name": marker}, Payload: codec.Compress([]byte(`{"name":"old"}`))}
		incoming := recordState{Fields: map[string]stamp{"name": {Physical: 2, Actor: "actor"}}, Payload: []byte{1, 0}}
		_, err := mergeRecord(current, incoming, nil)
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
			err := table.validateCheckpoint(checkpoint, keepFrames)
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
	store := mustStore(t, "s3://table-test/checkpoint", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "before", "score": 1})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Delete(ctx, hidden.ID()).Wait())

	controlStore := mustStore(t, "s3://table-test/checkpoint-control", WithBucket(bucket))
	copySegments := func() {
		for _, key := range server.ListObjects("checkpoint/tables/items/segments/") {
			object, ok := server.GetObject(key)
			require.True(t, ok)
			server.PutObject("checkpoint-control"+strings.TrimPrefix(key, "checkpoint"), object.Content)
		}
	}
	copySegments()
	control := mustOpen(ctx, t, controlStore, "items", testSchema())
	_, err := control.Read(ctx, hidden.ID())
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, table.writeCheckpoint(ctx))
	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Restore(ctx, hidden.ID()).Wait())
	copySegments()
	require.NoError(t, control.Refresh(ctx))

	restoredStore := mustStore(t, "s3://table-test/checkpoint", WithBucket(bucket))
	restored := mustOpen(ctx, t, restoredStore, "items", nil)
	mustRead(ctx, t, restored, hidden.ID())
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
	store := mustStore(t, "s3://table-test/checkpoint-optimistic", WithBucket(bucket), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	_, optimistic := table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, table.writeCheckpoint(ctx))

	readerStore := mustStore(t, "s3://table-test/checkpoint-optimistic", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	read := mustRead(ctx, t, reader, row.ID())
	value, ok := read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 1, value)

	require.NoError(t, store.Flush(ctx))
	require.NoError(t, optimistic.Wait())
	require.NoError(t, reader.Refresh(ctx))
	read = mustRead(ctx, t, reader, row.ID())
	value, ok = read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 2, value)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointPruneCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/checkpoint-prune", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "kept"})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Delete(ctx, hidden.ID()).Wait())
	require.NoError(t, table.writeCheckpoint(ctx))
	checkpoint, found, err := table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	covered := append([]string(nil), checkpoint.Meta.Coverage...)
	coveredSet := make(map[string]struct{}, len(covered))
	for _, name := range covered {
		coveredSet[name] = struct{}{}
	}

	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 9) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))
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
	assert.ErrorIs(t, table.runActive(ctx, table.compact), errInjectedCheckpointCrash)
	store.storage = base
	partial := server.ListObjects("checkpoint-prune/tables/items/segments/")
	assert.Greater(t, len(partial), 1)

	readerStore := mustStore(t, "s3://table-test/checkpoint-prune", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	assert.Len(t, reader.known, len(partial))
	require.NoError(t, table.prune(ctx))
	remaining := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Equal(t, []string{"checkpoint-prune/tables/items/segments/" + tail}, remaining)

	assert.Len(t, reader.known, len(partial))
	visibleRow := mustRead(ctx, t, reader, visible.ID())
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
	store := mustStore(t, "s3://table-test/checkpoint-coverage", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	var ids []string
	for score := range 2 {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Flush(ctx))
	}
	require.NoError(t, table.writeCheckpoint(ctx))
	checkpoint, found, err := table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.Len(t, checkpoint.Meta.Coverage, 2)

	base := store.storage
	store.storage = &failCheckpointDelete{objectStore: base, deleteBeforeFailure: 1, fail: true}
	assert.ErrorIs(t, table.prune(ctx), errInjectedCheckpointCrash)
	store.storage = base
	partial := server.ListObjects("checkpoint-coverage/tables/items/segments/")
	require.Len(t, partial, 1)
	remaining := strings.TrimPrefix(partial[0], "checkpoint-coverage/tables/items/segments/")
	require.NoError(t, table.writeCheckpoint(ctx))
	checkpoint, found, err = table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, []string{remaining}, checkpoint.Meta.Coverage)
	require.NoError(t, table.prune(ctx))
	assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))

	for score := 2; score < 10; score++ {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Flush(ctx))
		require.NoError(t, table.writeCheckpoint(ctx))
		checkpoint, found, err = table.readCheckpointVersion(ctx)
		require.NoError(t, err)
		require.True(t, found)
		assert.Len(t, checkpoint.Meta.Coverage, 1)
		require.NoError(t, table.prune(ctx))
		assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))
	}

	readerStore := mustStore(t, "s3://table-test/checkpoint-coverage", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	for _, id := range ids {
		mustRead(ctx, t, reader, id)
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
	store := mustStore(t, "s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.writeCheckpoint(ctx))
	pointerBefore, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	oldPointer := append([]byte(nil), pointerBefore.Content...)
	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	base := store.storage
	store.storage = &failCheckpointReplace{objectStore: base, fail: true}
	err := table.writeCheckpoint(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	store.storage = base
	pointerAfter, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	assert.Equal(t, oldPointer, pointerAfter.Content)

	readerStore := mustStore(t, "s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	result := mustRead(ctx, t, reader, row.ID())
	score, ok := result.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 2, score)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointConcurrentRebase(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	firstStore := mustStore(t, "s3://table-test/checkpoint-race", WithBucket(bucket))
	first := mustOpen(ctx, t, firstStore, "items", testSchema())
	_, receipt := writeValues(t, first, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, firstStore.Flush(ctx))
	require.NoError(t, first.writeCheckpoint(ctx))

	secondStore := mustStore(t, "s3://table-test/checkpoint-race", WithBucket(bucket))
	second := mustOpen(ctx, t, secondStore, "items", nil)
	_, receipt = writeValues(t, first, ctx, "", map[string]any{"score": 2})
	require.NoError(t, receipt.Wait())
	require.NoError(t, firstStore.Flush(ctx))
	barrier := &checkpointReplaceBarrier{objectStore: firstStore.storage, entered: make(chan struct{}, 2), release: make(chan struct{})}
	firstStore.storage = barrier
	secondStore.storage = barrier
	errs := make(chan error, 2)
	go func() { errs <- first.writeCheckpoint(ctx) }()
	go func() { errs <- second.writeCheckpoint(ctx) }()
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
	writerStore := mustStore(t, "s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "durable"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Flush(ctx))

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
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	close(barrier.release)
	require.NoError(t, <-refreshResult)
	loaded := mustRead(ctx, t, reader, row.ID())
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
	writerStore := mustStore(t, "s3://table-test/refresh-missing", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/refresh-missing", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	_, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "uncovered"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Flush(ctx))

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

func TestCheckpointInvalid(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	clock := stamp{Physical: 1, Actor: "w"}
	for _, tc := range []struct {
		name  string
		clock stamp
		row   recordState
	}{
		{"missing clock", stamp{}, recordState{Existence: clock}},
		{"bad actor", stamp{Physical: 1}, recordState{Existence: clock}},
		{"future row", clock, recordState{Existence: stamp{Physical: 2, Actor: clock.Actor}}},
		{"missing payload", clock, recordState{Existence: clock, Fields: map[string]stamp{"name": clock}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := diskCheckpoint{SchemaHash: items.hash, MaxClock: tc.clock, Records: map[string]recordState{"x": tc.row}}
			head, err := items.writeManifest(ctx, checkpoint.Manifest{Meta: meta})
			require.NoError(t, err)
			_, err = items.readCheckpointObject(ctx, head.ID, keepFrames)
			assert.ErrorIs(t, err, ErrInvalidSegment)
			m := checkpoint.Manifest{Meta: meta}
			assert.ErrorIs(t, items.writeShard(ctx, &m, 0, meta.Records, false), ErrInvalidSegment)
		})
	}
	for _, head := range []checkpoint.Pointer{{ID: "wrong-count"}, {ID: "../outside", Parts: 1}} {
		data, err := codec.Pack(checkpoint.ShardedPointerTag, head)
		require.NoError(t, err)
		require.NoError(t, items.store.storage.Write(ctx, items.key("checkpoint.bin"), data))
		assert.ErrorIs(t, items.writeCheckpoint(ctx), ErrInvalidSegment)
		retry, err := items.retryCheckpoint(ctx, "old", fs.ErrNotExist)
		assert.False(t, retry)
		assert.ErrorIs(t, err, ErrInvalidSegment)
	}
}

func TestCheckpointLists(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	require.NoError(t, items.writeCheckpoint(ctx))
	original := items.store.storage
	defer func() { items.store.storage = original }()
	items.store.storage = checkpointListing{objectStore: original, err: fs.ErrPermission}
	assert.ErrorIs(t, items.writeCheckpoint(ctx), fs.ErrPermission)
	_, err := items.buildCheckpoint(ctx, tableRoot{}, 0, &compaction{})
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.ErrorIs(t, items.prune(ctx), fs.ErrPermission)
	items.store.storage = checkpointListing{objectStore: original, err: fs.ErrNotExist}
	assert.NoError(t, items.prune(ctx))
	files := fstest.MapFS{"note.txt": {}, "archive/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	items.store.storage = checkpointListing{objectStore: original, entries: entries}
	assert.NoError(t, items.prune(ctx))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = items.segmentNames(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = items.checkpointObjects(canceled)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestMergePayload(t *testing.T) {
	clock := stamp{Physical: 1, Actor: "w"}
	restored := recordState{Existence: clock, Exists: true}
	got, err := mergeRecord(recordState{}, restored, nil)
	require.NoError(t, err)
	assert.Equal(t, restored, got)
	restored.Fields = map[string]stamp{"name": clock}
	restored.Payload = codec.Compress([]byte("{}"))
	items := Table{records: map[string]recordState{"x": {}}}
	err = items.mergeCheckpoint(diskCheckpoint{Records: map[string]recordState{"x": restored}})
	assert.ErrorIs(t, err, ErrInvalidSegment)
	assert.Empty(t, items.records["x"])
	restored.Payload = codec.Compress([]byte(`{"name":"valid"}`))
	_, err = mergeRecord(recordState{Payload: []byte{0xff}}, restored, nil)
	assert.Error(t, err)
}

// BenchmarkCompact measures an incremental checkpoint including cleanup.
// Retaining a version keeps the original segment and checkpoint alive.
func BenchmarkCompact(b *testing.B) {
	for _, pinned := range []bool{false, true} {
		b.Run(fmt.Sprintf("pinned=%t", pinned), func(b *testing.B) {
			ctx := b.Context()
			server, bucket := testBucket(b)
			server.SetRequestLogging(false)
			store := mustStore(b, "s3://table-test/compaction", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			b.Cleanup(func() { require.NoError(b, store.Close(context.Background())) })
			items := mustOpen(ctx, b, store, "items", testSchema())
			var id string
			for i := range 1000 {
				row, r := items.Insert(ctx, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				id = row.ID()
			}
			require.NoError(b, store.Flush(ctx))
			require.NoError(b, items.compact(ctx))
			if pinned {
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, -1) })
				require.NoError(b, r.err)
				_, err := items.Pin(ctx)
				require.NoError(b, err)
			}
			calls := new(objectCalls)
			store.storage = countedStore{store.storage, calls}
			var requests, read int64
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				b.StopTimer()
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				require.NoError(b, store.Flush(ctx))
				calls.requests.Store(0)
				calls.read.Store(0)
				b.StartTimer()
				if err := items.compact(ctx); err != nil {
					b.Fatal(err)
				}
				requests += calls.requests.Load()
				read += calls.read.Load()
			}
			b.ReportMetric(float64(requests)/float64(b.N), "calls/op")
			b.ReportMetric(float64(read)/float64(b.N), "read-B/op")
		})
	}
}

// Change the pin set immediately before the first publication attempt.
// Both attempts should publish the same immutable checkpoint.
type concurrentPins struct {
	objectStore
	change        func()
	before, after func()
	heads         []checkpoint.Pointer
}

func (s *concurrentPins) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	var root tableRoot
	if err := codec.Unpack(objectLiveRoot, data, &root); err != nil {
		return "", false, err
	}
	s.heads = append(s.heads, root.Head)
	switch len(s.heads) {
	case 1:
		s.change()
	case 2:
		if s.before != nil {
			s.before()
		}
	}
	tag, ok, err := s.objectStore.Replace(ctx, key, etag, data)
	if len(s.heads) == 2 && ok && s.after != nil {
		s.after()
	}
	return tag, ok, err
}

func TestCheckpointPins(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	empty := pin(t, a)
	b := openShards(t, server.URL())
	compact := func(change func()) {
		t.Helper()
		storage := &concurrentPins{objectStore: a.store.storage, change: change}
		a.store.storage = storage
		defer func() { a.store.storage = storage.objectStore }()
		require.NoError(t, a.compact(ctx))
		require.Len(t, storage.heads, 2)
		require.Equal(t, storage.heads[0], storage.heads[1])
	}
	row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, a.store.Flush(ctx))
	var v Version
	compact(func() { v = pin(t, b) })
	require.Len(t, server.ListObjects(a.key("segments/")), 1)
	checkScores(t, ctx, historical(t, a, v), map[string]int64{row.ID(): 1})
	require.NoError(t, b.Unpin(ctx, empty))
	writeValues(t, a, ctx, row.ID(), map[string]any{scoreField: 2})
	require.NoError(t, a.store.Flush(ctx))
	compact(func() { require.NoError(t, b.Unpin(ctx, v)) })
	require.Empty(t, server.ListObjects(a.key("segments/")))
	peer := openShards(t, server.URL())
	checkScores(t, ctx, peer, map[string]int64{row.ID(): 2})
	require.Equal(t, v+1, pin(t, peer))
}

// A second competing pin can win either side of the retried CAS. The
// collector must not delete from a stale directory in either case.
func TestCheckpointIndexRace(t *testing.T) {
	for _, when := range []string{"before", "after"} {
		t.Run(when, func(t *testing.T) {
			ctx := t.Context()
			server, _ := testBucket(t)
			server.SetRequestLogging(false)
			a := openShards(t, server.URL())
			pin(t, a)
			b := openShards(t, server.URL())
			row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
			require.NoError(t, a.store.Flush(ctx))
			change := func() { pin(t, b) }
			storage := &concurrentPins{objectStore: a.store.storage, change: change}
			if when == "before" {
				storage.before = change
			} else {
				storage.after = change
			}
			a.store.storage = storage
			defer func() { a.store.storage = storage.objectStore }()
			require.NoError(t, a.compact(ctx))
			require.GreaterOrEqual(t, len(storage.heads), 2)
			require.Equal(t, storage.heads[0], storage.heads[1])
			peer := openShards(t, server.URL())
			checkScores(t, ctx, historical(t, peer, 1), nil)
			for _, v := range []Version{2, 3} {
				checkScores(t, ctx, historical(t, peer, v), map[string]int64{row.ID(): 1})
				require.NoError(t, peer.Unpin(ctx, v))
			}
			require.NoError(t, peer.compact(ctx))
			require.Empty(t, server.ListObjects(a.key("segments/")))
		})
	}
}
