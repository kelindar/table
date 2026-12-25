package table

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreLimit(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(math.MaxInt64)}
	writer, err := New("s3://table-test/store-limit", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, writer.Close(ctx)) })
	table, err := writer.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	created, receipt := table.Insert(ctx, func(row *Row) error { return row.Set("name", "retained") })
	require.NoError(t, receipt.Wait())
	require.NoError(t, writer.Close(ctx))

	reader, err := New("s3://table-test/store-limit", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	opened, err := reader.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, testSchema(), opened.Schema())
	row, err := opened.Read(ctx, created.ID())
	require.NoError(t, err)
	value, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "retained", value)
}

func TestPendingBudget(t *testing.T) {
	store := &Store{options: options{MaxStorePendingWrites: 2, MaxStorePendingBytes: 4}}
	require.NoError(t, store.reservePending(1, 3))
	assert.ErrorIs(t, store.reservePending(1, 2), ErrBackpressure)
	assert.Equal(t, 1, store.pending)
	assert.Equal(t, int64(3), store.pendingBytes)
	require.NoError(t, store.reservePending(1, 0))
	require.NoError(t, store.reservePending(0, 1))
	assert.ErrorIs(t, store.reservePending(1, 0), ErrBackpressure)
	assert.Equal(t, 2, store.pending)
	assert.Equal(t, int64(4), store.pendingBytes)
	store.releasePending(1, 3)
	require.NoError(t, store.reservePending(1, 3))
}

func TestStoreOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "existing", test: testStoreOpen},
		{name: "branches", test: testStoreOpenBranches},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testStoreOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/open", WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Empty(t, store.tables)

	schema := testSchema()
	created, err := store.Open(ctx, "items", schema)
	require.NoError(t, err)
	schema["name"] = "REAL"
	assert.Equal(t, testSchema(), created.Schema())
	again, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.Same(t, created, again)
	opened, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Same(t, created, opened)

	reader, err := New("s3://table-test/open", WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	_, err = reader.Open(ctx, "items", Schema{"other": "TEXT"})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = reader.Open(ctx, "items", schema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, reader.tables)
	loaded, err := reader.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.Equal(t, created.Schema(), loaded.Schema())
}

func TestTableWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	first, err := New("s3://table-test/shared", WithBucket(bucket))
	require.NoError(t, err)
	second, err := New("s3://table-test/shared", WithBucket(bucket))
	require.NoError(t, err)
	t1, err := first.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	t2, err := second.Open(ctx, "items", nil)
	require.NoError(t, err)

	row1, r1 := writeValues(t, t1, ctx, "", map[string]any{"name": "one"})
	row2, r2 := writeValues(t, t2, ctx, "", map[string]any{"name": "two"})
	id1, id2 := row1.ID(), row2.ID()
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	require.NoError(t, t2.Refresh(ctx))

	seen := 0
	for _, err := range t1.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, 2, seen)
	_, err = t1.Read(ctx, id2)
	require.NoError(t, err)
	_, r1 = writeValues(t, t1, ctx, id1, map[string]any{"name": "first"})
	_, r2 = writeValues(t, t2, ctx, id1, map[string]any{"score": 9})
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	record, err := t1.Read(ctx, id1)
	require.NoError(t, err)
	name, ok := record.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "first", name)
	score, ok := record.Get[float64]("score")
	assert.True(t, ok)
	assert.Equal(t, 9.0, score)
}

func TestStoreValidation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	_, err := New("invalid")
	assert.Error(t, err)
	store, err := New("s3://table-test/prefix", WithBucket(bucket))
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.Open(canceled, "items", testSchema())
	assert.ErrorIs(t, err, context.Canceled)
	_, err = store.Open(canceled, "items", nil)
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, store.Flush(canceled), context.Canceled)

	for _, id := range []string{"", ".", "..", "a/b"} {
		_, err = store.Open(ctx, id, testSchema())
		assert.ErrorIs(t, err, ErrInvalidID)
	}
	_, err = store.Open(ctx, "items", Schema{})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = store.Open(ctx, "items", Schema{"name": ""})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, store.tables)
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	created, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	opened, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Same(t, created, opened)

	store.state.Store(storeClosing)
	_, err = store.Open(ctx, "other", testSchema())
	assert.ErrorIs(t, err, ErrClosed)
	_, err = store.Open(ctx, "other", nil)
	assert.ErrorIs(t, err, ErrClosed)
	store.state.Store(storeOpen)
	require.NoError(t, store.Close(ctx))
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
	assert.NoError(t, store.Close(ctx))
}

func testStoreOpenBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/open-branches", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	otherSchema := Schema{"other": "TEXT"}
	server.PutObject(store.key("items", "schema.bin"), mustPackSchema(t, otherSchema))
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrInvalidSchema)

	closing, err := New("s3://table-test/closing", WithBucket(bucket))
	require.NoError(t, err)
	closing.state.Store(storeClosing)
	_, err = closing.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.NoError(t, closing.Close(ctx))

	assert.NoError(t, store.Close(ctx))
	assert.NotNil(t, table)
}

func TestStoreManyTables(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/many", WithBucket(bucket))
	require.NoError(t, err)
	const count = 24
	for i := 0; i < count; i++ {
		table, err := store.Open(ctx, fmt.Sprintf("items-%d", i), testSchema())
		require.NoError(t, err)
		_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(i)})
		require.NoError(t, receipt.Wait())
	}
	require.NoError(t, store.Flush(ctx))
	other, err := New("s3://table-test/many", WithBucket(bucket))
	require.NoError(t, err)
	for i := 0; i < count; i++ {
		table, err := other.Open(ctx, fmt.Sprintf("items-%d", i), nil)
		require.NoError(t, err)
		seen := 0
		for row, err := range table.Each(ctx) {
			require.NoError(t, err)
			seen++
			score, ok := row.Get[float64]("score")
			assert.True(t, ok)
			assert.Equal(t, float64(i), score)
		}
		assert.Equal(t, 1, seen)
	}
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestConcurrent(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "close", test: testConcurrentClose},
		{name: "writers", test: testConcurrentWriters},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testConcurrentClose(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/concurrent-close", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(1)})

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { assert.NoError(t, store.Close(ctx)) })
	}
	wg.Wait()
	assert.NoError(t, receipt.Wait())
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
}

func TestCloseDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writer, err := New("s3://table-test/close-during-open", WithBucket(bucket))
	require.NoError(t, err)
	_, err = writer.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	require.NoError(t, writer.Close(ctx))

	store, err := New("s3://table-test/close-during-open", WithBucket(bucket), WithRefreshInterval(time.Millisecond))
	require.NoError(t, err)
	barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = barrier
	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "items", nil)
		opened <- err
	}()
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("Open did not reach refresh")
	}
	closed := make(chan error, 1)
	go func() { closed <- store.Close(ctx) }()
	assert.Eventually(t, func() bool { return store.state.Load() == storeClosing }, time.Second, time.Millisecond)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before initialization finished: %v", err)
	default:
	}
	close(barrier.release)
	require.NoError(t, <-opened)
	require.NoError(t, <-closed)
	assert.Contains(t, store.tables, "items")
	assert.Equal(t, storeClosed, store.state.Load())
}

func testConcurrentWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const writerCount = 6
	const rowsPerWriter = 24
	// Refresh explicitly below. Periodic polling would issue a second set
	// of reads under load and race the test's controlled refresh points.
	open := func(schema Schema) *Table {
		t.Helper()
		store, err := New("s3://table-test/stress", WithBucket(bucket), WithRefreshInterval(time.Hour))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items, err := store.Open(ctx, "items", schema)
		require.NoError(t, err)
		return items
	}
	tables := make([]*Table, writerCount)
	tables[0] = open(testSchema())
	for i := 1; i < writerCount; i++ {
		tables[i] = open(nil)
	}

	reader := open(nil)
	start := make(chan struct{})
	ids := make([]string, writerCount*rowsPerWriter)
	var wg sync.WaitGroup
	for writer, table := range tables {
		wg.Go(func() {
			<-start
			for n := range rowsPerWriter {
				created, receipt := table.Write(ctx, "", func(row *Row) error {
					if err := row.Set("name", fmt.Sprintf("writer-%d-row-%d", writer, n)); err != nil {
						return err
					}
					return row.Set("score", float64(n))
				})
				assert.NoError(t, receipt.Wait())
				ids[writer*rowsPerWriter+n] = created.ID()
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			for range 20 {
				if !assert.NoError(t, reader.Refresh(ctx)) {
					return
				}
				for _, err := range reader.Each(ctx) {
					if !assert.NoError(t, err) {
						return
					}
				}
			}
		})
	}
	close(start)
	wg.Wait()
	require.NoError(t, reader.Refresh(ctx))
	var seen []string
	for row, err := range reader.Each(ctx) {
		require.NoError(t, err)
		seen = append(seen, row.ID())
	}
	require.ElementsMatch(t, ids, seen)
	firstID := ids[0]
	require.NotEmpty(t, firstID)

	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	for writer, table := range tables {
		wg.Go(func() {
			_, receipt := table.Write(ctx, firstID, func(row *Row) error {
				return row.Set("score", float64(writer))
			})
			assert.NoError(t, receipt.Wait())
		})
	}
	wg.Wait()
	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	require.NoError(t, reader.Refresh(ctx))
	final, err := reader.Read(ctx, firstID)
	require.NoError(t, err)
	score, ok := final.Get[float64]("score")
	require.True(t, ok)
	assert.GreaterOrEqual(t, score, float64(0))
	assert.Less(t, score, float64(writerCount))
}

type panicListing struct {
	objectStore
	fail atomic.Bool
}

func (s *panicListing) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if s.fail.Load() {
		panic("listing unavailable")
	}
	return s.objectStore.List(ctx, key)
}

func TestMaintenancePanic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/maintenance-panic", WithBucket(bucket), WithRefreshInterval(10*time.Millisecond), WithWAL(t.TempDir()))
	require.NoError(t, err)
	storage := &panicListing{objectStore: store.storage}
	store.storage = storage
	t.Cleanup(func() {
		storage.fail.Store(false)
		assert.NoError(t, store.Close(context.Background()))
	})
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	storage.fail.Store(true)
	require.Eventually(t, func() bool {
		return table.Stats().RefreshError != nil
	}, time.Second, time.Millisecond)
	assert.ErrorContains(t, table.Stats().RefreshError, "listing unavailable")
	storage.fail.Store(false)
	require.Eventually(t, func() bool {
		return table.Stats().RefreshError == nil
	}, time.Second, time.Millisecond)
	require.NoError(t, store.Close(ctx))
}

func TestFlushClose(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store, err := New("s3://table-test/flush-close", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, receipt := items.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.err)

	// Pause an admitted flush between taking the snapshot and locking a table.
	tables, err := store.snapshot(ctx)
	require.NoError(t, err)
	_, err = store.Open(ctx, "later", testSchema())
	require.NoError(t, err)
	require.Len(t, tables, 1)
	assert.Same(t, items, tables[0])
	require.NoError(t, store.Close(ctx))
	assert.NoError(t, receipt.Wait())
	assert.NoError(t, flushTables(ctx, tables))
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
}

// Opening an unrelated table can take several requests. Existing handles must
// still be able to flush while that handle is being initialized.
func TestFlushDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/flush-open", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = barrier
	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "more", testSchema())
		opened <- err
	}()
	select {
	case <-barrier.entered:
		defer func() {
			close(barrier.release)
			assert.NoError(t, <-opened)
		}()
	case err := <-opened:
		t.Fatalf("Open returned before loading: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, receipt := items.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	flush, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	require.NoError(t, store.Flush(flush))
	require.NoError(t, receipt.Wait())
}

func TestParallelOpen(t *testing.T) {
	const shared = "items"
	barrier := &createBarrier{arrived: make(chan struct{}, 2), release: make(chan struct{})}
	_, bucket := testFaultBucket(t, barrier.handle)
	s, err := New("s3://table-test/parallel-open", WithBucket(bucket), WithWAL(t.TempDir()))
	require.NoError(t, err)
	defer func() { assert.NoError(t, s.Close(t.Context())) }()
	release := sync.OnceFunc(func() { close(barrier.release) })
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for _, id := range []string{"users", shared} {
		go func() { _, err := s.Open(ctx, id, testSchema()); results <- err }()
	}
	for range 2 {
		select {
		case <-barrier.arrived:
		case err := <-results:
			t.Fatalf("Open ended before both creates started: %v", err)
		case <-ctx.Done():
			t.Fatal("unrelated table opens blocked each other")
		}
	}
	wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	_, err = s.Open(wait, shared, nil)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	release()
	for range 2 {
		require.NoError(t, <-results)
	}
	again, err := s.Open(ctx, shared, nil)
	require.NoError(t, err)
	tables, err := s.snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, tables, 2)
	assert.True(t, tables[0] == again || tables[1] == again)
}

type schemaReads struct {
	objectStore
	release chan struct{}
	data    []byte
	calls   atomic.Int32
}

func (r *schemaReads) Read(ctx context.Context, _ string) ([]byte, error) {
	r.calls.Add(1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.release:
		return r.data, nil
	}
}

func TestSharedOpen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
		cancel bool
		want   error
		reads  int32
	}{
		{"matching", testSchema(), false, nil, 1},
		{"different", Schema{"other": "TEXT"}, false, ErrInvalidSchema, 1},
		{"retry", nil, true, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const id = "cached"
				schema := testSchema()
				defs := mustFields(schema)
				table := &Table{schema: schema, fields: defs, hash: defs.hash(schema)}
				reads := &schemaReads{release: make(chan struct{}), data: mustPackSchema(t, schema)}
				s := &Store{storage: reads, tables: map[string]*Table{id: table}, opening: make(map[string]*openWait)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				first := make(chan error, 1)
				go func() { _, err := s.Open(ctx, id, nil); first <- err }()
				synctest.Wait()
				second := make(chan error, 1)
				go func() {
					got, err := s.Open(t.Context(), id, tc.schema)
					if err == nil {
						assert.Same(t, table, got)
					}
					second <- err
				}()
				synctest.Wait()
				if tc.cancel {
					cancel()
					assert.ErrorIs(t, <-first, context.Canceled)
				}
				close(reads.release)
				if !tc.cancel {
					assert.NoError(t, <-first)
				}
				assert.ErrorIs(t, <-second, tc.want)
				assert.Equal(t, tc.reads, reads.calls.Load())
				assert.Empty(t, s.opening)
			})
		})
	}
}

func TestAmbientConnection(t *testing.T) {
	server, _ := testBucket(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("S3_ENDPOINT", server.URL())
	ctx := context.Background()
	store, err := New("s3://table-test/ambient")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table, err := store.Open(ctx, "items", Schema{"name": "TEXT"})
	require.NoError(t, err)
	row, receipt := table.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "notebook")
	})
	require.NoError(t, receipt.Wait())

	other, err := New("s3://table-test/ambient")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	opened, err := other.Open(ctx, "items", nil)
	require.NoError(t, err)
	loaded, err := opened.Read(ctx, row.ID())
	require.NoError(t, err)
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)
}

func TestDiscovery(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/discovery"
	writer, err := New(location, WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, writer.Close(context.Background())) })
	reader, err := New(location, WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close(context.Background())) })
	for _, id := range []string{"z", "a"} {
		_, err = writer.Open(ctx, id, testSchema())
		require.NoError(t, err)
	}
	for _, key := range []string{"file", "partial/orphan"} {
		require.NoError(t, writer.storage.Write(ctx, writer.key("", key), []byte("ignored")))
	}
	names, err := reader.Tables(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "z"}, names)
	defs, err := reader.Schemas(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]Schema{"a": testSchema(), "z": testSchema()}, defs)
	clear(defs["z"])
	again, err := reader.Schemas(ctx)
	require.NoError(t, err)
	assert.Equal(t, testSchema(), again["z"])

	require.NoError(t, writer.storage.Write(ctx, writer.key("broken", "schema.bin"), []byte("bad")))
	partial, err := reader.Schemas(ctx)
	require.Error(t, err)
	assert.Nil(t, partial)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = reader.Tables(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	require.NoError(t, reader.Close(ctx))
	_, err = reader.Tables(ctx)
	assert.ErrorIs(t, err, ErrClosed)
}

func TestEmbeddingOwnership(t *testing.T) {
	raw := []float32{1, 2}
	var s Store
	_, err := s.EmbedText(t.Context(), "input")
	require.ErrorIs(t, err, ErrInvalidValue)
	s.options.Embedder = testEmbedder(func(context.Context, string) ([]float32, error) { return raw, nil })
	got, err := s.EmbedText(t.Context(), "input")
	require.NoError(t, err)
	require.Equal(t, raw, got)
	got[0] = 0
	assert.Equal(t, float32(1), raw[0])
}
