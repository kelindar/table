package table

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustStore(t testing.TB, location string, opts ...Option) *Store {
	t.Helper()
	store, err := New(location, opts...)
	require.NoError(t, err, "creating store %s", location)
	return store
}

func mustOpen(ctx context.Context, t testing.TB, store *Store, name string, schema Schema) *Table {
	t.Helper()
	table, err := store.Open(ctx, name, schema)
	require.NoError(t, err, "opening table %s", name)
	return table
}

func mustRead(ctx context.Context, t testing.TB, table *Table, id string) Row {
	t.Helper()
	row, err := table.Read(ctx, id)
	require.NoError(t, err, "reading row %s", id)
	return row
}

func testBucket(t testing.TB) (*mock.Server, *s3.Bucket) {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	return server, testBucketAt(server.URL())
}

func testBucketAt(url string) *s3.Bucket {
	key := aws.DeriveKey(url, "access", "secret", "us-east-1", "s3")
	return s3.NewBucket(key, "table-test")
}

const (
	nameField  = "name"
	scoreField = "score"
	valueField = "value"
	validName  = "valid"
)

func testSchema() Schema {
	return Schema{
		"name":  "TEXT",
		"score": "REAL",
	}
}

func writeValues(t *testing.T, table *Table, ctx context.Context, id string, values map[string]any) (Row, Receipt) {
	t.Helper()
	row, receipt := table.Write(ctx, id, func(row *Row) error {
		for field, value := range values {
			if err := row.Set(field, value); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, receipt.err)
	return row, receipt
}

func benchmarkReadTable() *Table {
	table := &Table{store: &Store{started: time.Now()}, fields: mustFields(testSchema()), records: make(map[string]recordState, 1024)}
	for i := 0; i < 1024; i++ {
		id := fmt.Sprintf("row-%04d", i)
		marker := stamp{Physical: 1, Actor: "benchmark"}
		table.records[id] = recordState{
			Exists:  true,
			Fields:  testFields(map[string]stamp{nameField: marker, scoreField: marker}, marker),
			Payload: codec.Compress([]byte(fmt.Sprintf(`{"name":%q,"score":%d}`, id, i))),
		}
	}
	return table
}

func BenchmarkReadHot(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row, err := table.Read(ctx, "row-0512")
		score, scoreOK := row.Get[float64]("score")
		if err != nil || !scoreOK || score != 512 {
			b.Fatal(err)
		}
	}
}

func TestReadActivity(t *testing.T) {
	for _, operation := range []string{"read", "scan"} {
		t.Run(operation, func(t *testing.T) {
			table := benchmarkReadTable()
			previous := -int64(time.Hour)
			table.lastUsed.Store(previous)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			finished := make(chan error, 1)
			table.mu.RLock()
			go func() {
				if operation == "read" {
					_, err := table.Read(ctx, "row-0512")
					finished <- err
					return
				}
				for _, err := range table.Each(ctx) {
					finished <- err
					return
				}
			}()
			select {
			case err := <-finished:
				table.mu.RUnlock()
				assert.NoError(t, err)
			case <-ctx.Done():
				table.mu.RUnlock()
				<-finished
				t.Fatal("resident reads must not acquire the exclusive view lock")
			}
			assert.Greater(t, table.lastUsed.Load(), previous)
		})
	}
}

func BenchmarkEach(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var score float64
		for row, err := range table.Each(ctx) {
			if err != nil {
				b.Fatal(err)
			}
			value, ok := row.Get[float64]("score")
			if ok {
				score += value
			}
		}
		runtime.KeepAlive(score)
	}
}

func BenchmarkParallelRead(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := table.Read(ctx, "row-0512")
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkParallelEach(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			for row, err := range table.Each(ctx) {
				if err != nil {
					b.Error(err)
					return
				}
				_, _ = row.Get[float64]("score")
			}
		}
	})
}

func BenchmarkParallelGet(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	snapshot, err := table.Read(ctx, "row-0512")
	if err != nil {
		b.Fatal(err)
	}
	for _, fields := range []string{"field", "two"} {
		b.Run(fields, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				row := snapshot
				for pb.Next() {
					score, scoreOK := row.Get[float64]("score")
					if !scoreOK || score != 512 {
						b.Error("score changed")
						return
					}
					if fields == "two" {
						name, nameOK := row.Get[string]("name")
						if !nameOK || name != "row-0512" {
							b.Error("name changed")
							return
						}
					}
				}
			})
		})
	}
}

func BenchmarkParallelApply(b *testing.B) {
	table := benchmarkReadTable()
	mutation := mutation{
		ID:    "row-0512",
		Stamp: stamp{Physical: 1},
		Field: "score",
		Value: cell{Type: schema.Real, Number: 1},
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			table.mu.Lock()
			err := table.apply(mutation)
			table.mu.Unlock()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

const benchmarkExisting = "WriteExisting"

func BenchmarkWriteAdmission(b *testing.B) {
	for _, operation := range []string{"Insert", "WriteGenerated", "WriteSupplied", benchmarkExisting} {
		b.Run(operation, func(b *testing.B) {
			benchmarkWriteAdmission(b, operation)
		})
	}
}

func benchmarkWriteAdmission(b *testing.B, operation string) {
	table := benchmarkReadTable()
	// Leave room for a new row without starting an asynchronous block build
	// while the benchmark removes the row between iterations.
	delete(table.records, "row-0000")
	delete(table.records, "row-0001")
	table.initColumns()
	ctx, cancel := context.WithCancel(context.Background())
	table.store = &Store{actor: "bench", ctx: ctx, started: time.Now()}
	defer cancel()
	table.fields = mustFields(Schema{
		"name":  "TEXT",
		"score": "REAL",
	})
	options, err := (options{}).defaults()
	if err != nil {
		b.Fatal(err)
	}
	options.FlushInterval = time.Hour
	table.store.options = options
	table.queue = make([]queued, 0, 1)
	table.start()
	defer table.stopFlush()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		edit := func(row *Row) error { return row.Set("score", float64(i)) }
		var row Row
		var receipt Receipt
		switch operation {
		case "Insert":
			row, receipt = table.Insert(ctx, edit)
		case "WriteGenerated":
			row, receipt = table.Write(ctx, "", edit)
		case "WriteSupplied":
			row, receipt = table.Write(ctx, "caller-supplied-row-id", edit)
		case benchmarkExisting:
			row, receipt = table.Write(ctx, "row-0512", edit)
		}
		if receipt.err != nil {
			b.Fatal(receipt.err)
		}
		runtime.KeepAlive(row)
		if operation != benchmarkExisting {
			delete(table.records, row.ID())
			table.columns.Visible--
		}
		// This fixture has no uploads and its flush timer is an hour away.
		table.store.releasePending(1, table.pendingBytes)
		table.queue = table.queue[:0]
		table.queueBytes, table.pending, table.pendingBytes = 0, 0, 0
	}
}

func BenchmarkWriteRows(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			options, err := (options{}).defaults()
			require.NoError(b, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			options.FlushInterval = time.Hour
			table := &Table{
				store:  &Store{actor: "bench", options: options, ctx: ctx, started: time.Now()},
				fields: make(fields, width), records: make(map[string]recordState),
				queue: make([]queued, 0, 1),
			}
			values := make(map[string]cell, width)
			for i := 0; i < width; i++ {
				id := fmt.Sprintf("field-%d", i)
				table.fields[id] = definition{Kind: schema.Real}
				values[id] = cell{Type: schema.Real, Number: float64(i)}
			}
			require.NoError(b, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Existence: existenceVisible, Values: values}))
			table.start()
			defer table.stopFlush()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row, receipt := table.Write(ctx, "row", func(row *Row) error {
					return row.Set("field-0", float64(i))
				})
				if receipt.err != nil {
					b.Fatal(receipt.err)
				}
				runtime.KeepAlive(row)
				table.store.releasePending(1, table.pendingBytes)
				table.queue = table.queue[:0]
				table.queueBytes, table.pending, table.pendingBytes = 0, 0, 0
			}
		})
	}
}

func TestCursorBoundary(t *testing.T) {
	for _, n := range []int{0, 1, 63, 64, 65, 128, 129} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			items := &Table{store: &Store{started: time.Now()}, records: make(map[string]recordState)}
			var want []string
			for i := range n {
				id := fmt.Sprint(i)
				items.records[id] = recordState{Exists: i%3 != 0}
				if i%3 != 0 {
					want = append(want, id)
				}
			}
			items.columns.Visible = len(want)
			ctx, cancel := context.WithCancel(t.Context())
			next, stop, err := items.Cursor(ctx)
			cancel()
			require.NoError(t, err)
			defer stop()

			// Flip every tombstone and visible row before the first read.
			items.mu.Lock()
			for id, r := range items.records {
				before := r
				r.Exists = !r.Exists
				items.putRow(id, before, r)
			}
			items.mu.Unlock()
			var got []string
			for row, ok := next(); ok; row, ok = next() {
				got = append(got, row.ID())
			}
			assert.ElementsMatch(t, want, got)
			stop()
			_, ok := next()
			assert.False(t, ok)

			next, stop, err = items.Cursor(t.Context())
			require.NoError(t, err)
			stop()
			_, ok = next()
			assert.False(t, ok)
		})
	}
}

// A receipt can wake its waiter while the upload callback still holds the
// command lock. Maintenance intentionally skips a busy table.
func hibernateTable(ctx context.Context, t *testing.T, table *Table) {
	t.Helper()
	require.NoError(t, table.commandMu.Acquire(ctx))
	table.lastUsed.Store(-int64(24 * time.Hour))
	table.commandMu.Unlock()
	table.maintain(ctx)
	require.False(t, table.isActive())
}

func checkClosedRead(t *testing.T, table *Table, id string, sleeping bool) {
	t.Helper()
	ctx := context.Background()
	row, err := table.Read(ctx, id)
	if sleeping {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, ErrClosed)
	} else {
		require.NoError(t, err)
		value, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "retained", value)
	}
	seen := 0
	for row, err := range table.Each(ctx) {
		seen++
		if sleeping {
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, err, ErrClosed)
		} else {
			assert.NoError(t, err)
			assert.Equal(t, id, row.ID())
		}
	}
	assert.Equal(t, 1, seen)
}

func TestClosedReads(t *testing.T) {
	for _, sleeping := range []bool{false, true} {
		name := "active"
		if sleeping {
			name = "sleeping"
		}
		t.Run(name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store := mustStore(t, "s3://table-test/closed-reads", WithBucket(bucket), WithRefreshInterval(time.Hour))
			t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
			table := mustOpen(ctx, t, store, "items", testSchema())
			created, receipt := table.Insert(ctx, func(row *Row) error {
				return row.Set("name", "retained")
			})
			require.NoError(t, receipt.Wait())
			if sleeping {
				hibernateTable(ctx, t, table)
			}

			canceled, cancel := context.WithCancel(ctx)
			cancel()
			assert.ErrorIs(t, store.Close(canceled), context.Canceled)
			checkClosedRead(t, table, created.ID(), sleeping)
			require.NoError(t, store.Close(ctx))
			checkClosedRead(t, table, created.ID(), sleeping)
			value, ok := created.Get[string]("name")
			assert.True(t, ok)
			assert.Equal(t, "retained", value)
			assert.Equal(t, testSchema(), table.Schema())
		})
	}
}

func TestIdleReload(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/idle-reload", WithBucket(bucket), WithRefreshInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	table.commandMu.Lock()
	table.lastUsed.Store(-int64(24 * time.Hour))
	table.maintain(ctx)
	table.commandMu.Unlock()
	require.True(t, table.isActive())
	table.maintain(ctx)
	assert.False(t, table.isActive())
	assert.Nil(t, table.records)

	reloaded := mustRead(ctx, t, table, row.ID())
	name, ok := reloaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "saved", name)
	assert.True(t, table.isActive())
	require.NoError(t, store.Close(ctx))
}

func TestIdleClosed(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/idle-closed", WithBucket(bucket), WithRefreshInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	hibernateTable(ctx, t, table)
	require.NoError(t, store.Close(ctx))
	_, err := table.Read(ctx, "row")
	assert.ErrorIs(t, err, ErrClosed)
	_, receipt := table.Write(ctx, "", func(*Row) error { t.Fatal("callback after close"); return nil })
	assert.ErrorIs(t, receipt.err, ErrClosed)
	receipt = table.Delete(ctx, "row")
	assert.ErrorIs(t, receipt.err, ErrClosed)
	assert.ErrorIs(t, table.Refresh(ctx), ErrClosed)
	assert.ErrorIs(t, table.writeCheckpoint(ctx), ErrClosed)
	assert.ErrorIs(t, table.prune(ctx), ErrClosed)
}

func TestWakeClosing(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithRefreshInterval(time.Hour)}
	store := mustStore(t, "s3://table-test/wake-closing", options...)
	table := mustOpen(ctx, t, store, "items", testSchema())
	hibernateTable(ctx, t, table)

	// Leave a recovered mutation in the sleeping table's log.
	log, err := wal.OpenFor(store.options.WALDir, store.destination, store.prefix, table.id)
	require.NoError(t, err)
	payload, err := codec.Pack(objectMutation, mutation{ID: "recovered", Stamp: stamp{Physical: 1, Actor: "writer"}, Existence: existenceVisible})
	require.NoError(t, err)
	_, err = log.Append(payload)
	require.NoError(t, err)
	require.NoError(t, log.Close())
	blocked := &blockedList{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = blocked
	read := make(chan error, 1)
	go func() { _, err := table.Read(ctx, "recovered"); read <- err }()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("wake did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- store.Close(ctx) }()
	require.Eventually(t, func() bool { return store.state.Load() == storeClosing }, time.Second, time.Millisecond)
	close(blocked.release)
	assert.ErrorIs(t, <-read, ErrClosed)
	require.NoError(t, <-closed)
	assert.False(t, table.isActive())
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)

	reopened := mustStore(t, "s3://table-test/wake-closing", options...)
	recovered := mustOpen(ctx, t, reopened, "items", nil)
	mustRead(ctx, t, recovered, "recovered")
	require.NoError(t, reopened.Close(ctx))
}

type failedDrain struct{ objectStore }

func (failedDrain) Write(context.Context, string, []byte) error { return errInjectedCheckpointCrash }

// Simulate two pre-upgrade writers using different root spellings.
func seedRootLogs(t *testing.T, writer *Store, aliasID string) string {
	t.Helper()
	ctx := t.Context()
	items := mustOpen(ctx, t, writer, "items", testSchema())
	row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, r.err)
	alias, err := wal.OpenFor(writer.options.WALDir, writer.destination, ".", "items")
	require.NoError(t, err)
	data, err := codec.Pack(objectMutation, mutation{ID: aliasID, Stamp: stamp{Physical: 1, Actor: "peer"}, Existence: existenceVisible})
	require.NoError(t, err)
	_, err = alias.Append(data)
	require.NoError(t, err)
	require.NoError(t, alias.Close())
	writer.cancelRefresh()
	require.NoError(t, writer.stopUploads())

	return row.ID()
}

func TestReplayBudget(t *testing.T) {
	const aliasID = "peer-row"
	_, bucket := testBucket(t)
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *Store {
		return mustStore(t, "s3://table-test", WithBucket(bucket), WithWAL(dir), WithStorePending(1, 1<<20), WithFlushInterval(time.Hour))
	}
	rowID := seedRootLogs(t, open(), aliasID)
	reader := open()
	reader.newSegmentID = func() (string, error) { return "", errInjectedCheckpointCrash }
	_, err := reader.Open(ctx, "items", nil)
	require.ErrorIs(t, err, errInjectedCheckpointCrash)
	require.Zero(t, reader.pending)
	reader.newSegmentID = nil
	original := reader.storage
	reader.storage = failedDrain{original}
	_, err = reader.Open(ctx, "items", nil)
	require.ErrorIs(t, err, errInjectedCheckpointCrash)
	require.Zero(t, reader.pending)
	require.Zero(t, reader.pendingBytes)
	reader.storage = original
	require.NoError(t, reader.Close(ctx))
	// The per-table limit alone must also trigger a drain.
	reader = mustStore(t, "s3://table-test", WithBucket(bucket), WithWAL(dir), WithPending(1, 1<<20))
	recovered := mustOpen(ctx, t, reader, "items", nil)
	mustRead(ctx, t, recovered, rowID)
	mustRead(ctx, t, recovered, aliasID)
	require.NoError(t, reader.Close(ctx))
	peer := open()
	reopened := mustOpen(ctx, t, peer, "items", nil)
	mustRead(ctx, t, reopened, rowID)
	mustRead(ctx, t, reopened, aliasID)
	require.NoError(t, peer.Close(ctx))
}

// Tests can pause between publishing a checkpoint and deleting the segments
// it covers. Production performs both steps automatically.
func (t *Table) writeCheckpoint(ctx context.Context) error {
	return t.runActive(ctx, func(ctx context.Context) error {
		if err := t.loadSchema(ctx); err != nil {
			return err
		}
		_, err := t.disk().CheckpointObjects(ctx)
		return err
	})
}

func (t *Table) prune(ctx context.Context) error {
	return t.runActive(ctx, func(ctx context.Context) error {
		m, found, err := t.readCheckpointVersion(ctx)
		if err != nil || !found {
			return err
		}
		names, err := t.disk().SegmentNames(ctx)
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
	root, _, err := t.disk().ReadRoot(ctx)
	if err != nil || root.Head.ID == "" {
		return checkpoint.Manifest{}, false, err
	}
	m, err := t.disk().ReadCurrent(ctx, root, keepFrames)
	if err != nil {
		return checkpoint.Manifest{}, false, err
	}
	plan := version.Retention[Version]{Names: m.Meta.Coverage}
	err = plan.Retain(ctx, t.disk().Checkpoints(), root, m)
	m.Meta.Coverage = plan.Prunable()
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

func (s *movingCheckpoint) ReadVersion(_ context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "/schema.bin") {
		return s.schema, "schema", nil
	}
	s.version++
	id := fmt.Sprint(s.version)
	data, err := codec.Pack(version.LiveRootTag, tableRoot{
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
		_, err := items.disk().CheckpointObjects(t.Context())
		require.ErrorIs(t, err, checkpoint.ErrConflict)
		assert.Positive(t, time.Since(start))
		// A continuously changing root must yield to cancellation between reads.
		for _, publish := range []bool{false, true} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			if publish {
				_, err = items.changeVersion(ctx, 0)
			} else {
				_, err = items.disk().CheckpointObjects(ctx)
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

type checkpointListing struct {
	objectStore
	entries []fs.DirEntry
	err     error
}

func (s checkpointListing) List(context.Context, string) ([]fs.DirEntry, error) {
	return s.entries, s.err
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

// BenchmarkReadTail compares point reads with and without a writer flushing
// and checkpointing a different row. Allocation counters include both workers.
func BenchmarkReadTail(b *testing.B) {
	ctx := b.Context()
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	s := mustStore(b, "s3://table-test/latency", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(b, s.Close(ctx)) }()
	t := mustOpen(ctx, b, s, "items", Schema{nameField: textType, scoreField: realType})
	ids := seedCatalog(b, t, 10000, 2)
	require.NoError(b, t.runActive(ctx, t.compact))
	for _, busy := range []bool{false, true} {
		b.Run(fmt.Sprintf("compact=%t", busy), func(b *testing.B) {
			if busy {
				stop := checkpointContinuously(b, t, ids[1])
				defer stop()
			}
			measureReadTail(b, t, ids[0])
		})
	}
}

func measureReadTail(b *testing.B, t *Table, id string) {
	ctx := b.Context()
	var samples [32768]int64
	for i := 0; b.Loop(); i++ {
		start := time.Now()
		_, err := t.Read(ctx, id)
		elapsed := time.Since(start).Nanoseconds()
		// Reservoir sampling covers the entire run with bounded memory.
		slot := i
		if i >= len(samples) {
			slot = rand.IntN(i + 1)
		}
		if slot < len(samples) {
			samples[slot] = elapsed
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	reportLatency(b, samples[:min(b.N, len(samples))])
}

func checkpointContinuously(b *testing.B, t *Table, id string) func() {
	ctx := b.Context()
	var stop atomic.Bool
	var cycles int
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			_, r := t.Write(ctx, id, func(row *Row) error { return row.Set(scoreField, -cycles-1) })
			if err = r.err; err != nil {
				return
			}
			if err = t.store.Flush(ctx); err != nil {
				return
			}
			if err = t.runActive(ctx, t.compact); err != nil {
				return
			}
			cycles++
		}
	}()
	return func() {
		stop.Store(true)
		<-done
		require.NoError(b, err)
		b.ReportMetric(float64(cycles), "cycles")
	}
}
