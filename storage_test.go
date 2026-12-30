package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageContext(t *testing.T) {
	ctx := t.Context()
	// The handler cancels the request only after it reaches the server.
	// A timeout before arrival must not count as in-flight cancellation.
	arrivals := make(chan context.CancelFunc, 1)
	_, bucket := storetest.Bucket(t, func(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
		select {
		case cancel := <-arrivals:
			cancel()
			<-req.Context().Done()
			return true
		default:
			return false
		}
	})
	store := mustStore(t, "s3://table-test/storage-context", WithBucket(bucket), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	for _, tc := range []struct {
		name    string
		request func(context.Context) error
	}{
		{"OpenContext", func(ctx context.Context) error {
			_, err := bucket.OpenContext(ctx, "storage-context/tables/items/schema.bin")
			return err
		}},
		{"List", func(ctx context.Context) error {
			var failures []error
			for entry, err := range bucket.List(ctx, "storage-context/tables/items/segments") {
				assert.Nil(t, entry)
				failures = append(failures, err)
			}
			require.Len(t, failures, 1)
			return failures[0]
		}},
	} {
		expired, cancel := context.WithDeadline(ctx, time.Now())
		assert.ErrorIs(t, tc.request(expired), context.DeadlineExceeded, tc.name)
		cancel()

		request, stop := context.WithTimeout(ctx, 3*time.Second)
		arrivals <- stop
		err := tc.request(request)
		stop()
		require.ErrorIs(t, err, context.Canceled, tc.name)
		require.Empty(t, arrivals)
	}

	writeCtx, cancel := context.WithCancel(ctx)
	_, receipt := table.Write(writeCtx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	cancel()
	assert.ErrorIs(t, receipt.Wait(), context.Canceled)
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	require.NoError(t, store.Flush(waitCtx))
	assert.NoError(t, receipt.Wait())
	cancel()
	require.NoError(t, store.Close(ctx))
}

var errInjectedRefresh = errors.New("injected refresh failure")

type stalledObjects struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

type cancelingList struct {
	objectStore
	cancel context.CancelFunc
}

func (s cancelingList) List(ctx context.Context, _ string) ([]fs.DirEntry, error) {
	s.cancel()
	return nil, ctx.Err()
}

func (s *stalledObjects) Write(ctx context.Context, key string, data []byte) error {
	if strings.Contains(key, "/segments/") {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.objectStore.Write(ctx, key, data)
}

func TestStorageFailureBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/failures", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	assert.Error(t, table.loadSchema(ctx))
	server.DisableErrorSimulation()

	objects := &stalledObjects{
		objectStore: store.storage,
		entered:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	store.storage = objects
	_, receipt := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NoError(t, table.call(ctx, func() error { return table.flushQueued() }))
	select {
	case <-objects.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not stall")
	}
	deadline, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, store.Flush(deadline), context.DeadlineExceeded)
	cancel()
	close(objects.release)
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	emptyStore := mustStore(t, "s3://table-test/missing-list", WithBucket(bucket))
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err := emptyStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	server.DisableErrorSimulation()

	assert.NoError(t, store.Close(ctx))
}

func TestStorageDirectBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/direct", WithBucket(bucket))
	require.NoError(t, err)
	table := mustOpen(ctx, t, store, "items", testSchema())

	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	_, _, err = store.readSchema(&countContext{cancelAt: 1}, "items")
	assert.ErrorIs(t, err, context.Canceled)

	otherSchema := Schema{"other": "TEXT"}
	otherData := mustPackSchema(t, otherSchema)
	server.PutObject("direct/tables/items/schema.bin", otherData)
	assert.ErrorIs(t, table.loadSchema(ctx), ErrInvalidSchema)

	server.PutObject("empty/tables/items/schemas/nested/file.bin", []byte("ignored"))
	emptyStore := mustStore(t, "s3://table-test/empty", WithBucket(bucket))
	_, err = emptyStore.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)

	assert.ErrorIs(t, store.Flush(&countContext{cancelAt: 3}), context.Canceled)

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err = store.Open(ctx, "other", testSchema())
	assert.Error(t, err)
	server.DisableErrorSimulation()
	assert.NoError(t, store.Close(ctx))
}

func TestStorageTransportFailures(t *testing.T) {
	var faultMu sync.RWMutex
	var failure *failRequest
	server, bucket := storetest.Bucket(t, func(_ *mock.Server, w http.ResponseWriter, req *http.Request) bool {
		faultMu.RLock()
		current := failure
		faultMu.RUnlock()
		if current == nil || !current.matches(req) {
			return false
		}
		http.Error(w, "injected request failure", http.StatusInternalServerError)
		return true
	})
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/transport", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/transport", WithBucket(bucket), WithRefreshInterval(time.Hour))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	_, receipt := writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait())

	setFailure := func(method, path string, query int) {
		faultMu.Lock()
		failure = &failRequest{method: method, path: path, query: query}
		faultMu.Unlock()
	}
	clearFailure := func() {
		faultMu.Lock()
		failure = nil
		faultMu.Unlock()
	}
	setFailure("", "/segments/", -1)
	err := reader.Refresh(ctx)
	assert.Error(t, err)
	setFailure("", "/segments/", 1)
	assert.Error(t, reader.Refresh(ctx))
	clearFailure()

	_, receipt = writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait())
	cancelCtx, cancelRefresh := context.WithCancel(ctx)
	storage := readerStore.storage
	readerStore.storage = cancelingList{objectStore: storage, cancel: cancelRefresh}
	err = reader.Refresh(cancelCtx)
	cancelRefresh()
	readerStore.storage = storage
	assert.ErrorIs(t, err, context.Canceled)

	setFailure("", "/schema.bin", -1)
	assert.Error(t, table.loadSchema(ctx))
	setFailure("", "/schema.bin", -1)
	assert.Error(t, table.loadSchema(ctx))
	clearFailure()

	writeStore := mustStore(t, "s3://table-test/write-fail", WithBucket(bucket))
	setFailure(http.MethodPut, "write-fail/", 0)
	_, err = writeStore.Open(ctx, "items", testSchema())
	assert.Error(t, err)
	clearFailure()

	server.PutObject("read-fail/tables/items/schema.bin", mustPackSchema(t, testSchema()))
	readStore := mustStore(t, "s3://table-test/read-fail", WithBucket(bucket))
	setFailure("", "/schema.bin", -1)
	_, err = readStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	clearFailure()

	server.PutObject("bad-list/tables/items/schema.bin", []byte("bad"))
	badList := mustStore(t, "s3://table-test/bad-list", WithBucket(bucket))
	_, err = badList.Open(ctx, "items", nil)
	assert.Error(t, err)

	assert.NoError(t, readerStore.Close(ctx))
	assert.NoError(t, readStore.Close(ctx))
	assert.NoError(t, writeStore.Close(ctx))
	assert.NoError(t, badList.Close(ctx))
	assert.NoError(t, store.Close(ctx))
}

func mustPackSchema(t *testing.T, schema Schema) []byte {
	t.Helper()
	data, err := codec.Pack(schemaTag, diskSchema{schema, schemaHash(schema)})
	require.NoError(t, err)
	return data
}

type failRequest struct {
	method string
	path   string
	query  int
}

func (f failRequest) matches(req *http.Request) bool {
	target, _ := url.QueryUnescape(req.URL.Path + "?" + req.URL.RawQuery)
	if (f.method != "" && req.Method != f.method) || !strings.Contains(target, f.path) {
		return false
	}
	return f.query == 0 || (f.query > 0 && req.URL.RawQuery != "") || (f.query < 0 && req.URL.RawQuery == "")
}

type countContext struct {
	calls    int
	cancelAt int
}

func (c *countContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *countContext) Done() <-chan struct{}       { return nil }
func (c *countContext) Value(any) any               { return nil }
func (c *countContext) Err() error {
	c.calls++
	if c.calls >= c.cancelAt {
		return context.Canceled
	}
	return nil
}

func TestStorageTimeout(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/timeout", WithBucket(bucket))
	mustOpen(context.Background(), t, store, "items", testSchema())
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	assert.ErrorIs(t, store.Flush(ctx), context.DeadlineExceeded)
	assert.NoError(t, store.Close(context.Background()))
}

func benchmarkSize(b *testing.B, name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	require.NoError(b, err, name)
	require.Positive(b, n, name)
	return n
}

// BenchmarkReplication uses the mock bucket unless TABLE_BENCH_S3 is set.
// Live runs leave objects under a fresh prefix. Use -benchtime=1x.
func BenchmarkReplication(b *testing.B) {
	rows := benchmarkSize(b, "TABLE_BENCH_ROWS", 1024)
	writers := benchmarkSize(b, "TABLE_BENCH_WRITERS", 2)
	require.LessOrEqual(b, writers, rows)
	options := []Option{WithRefreshInterval(time.Hour)}
	location := os.Getenv("TABLE_BENCH_S3")
	if location == "" {
		server, bucket := testBucket(b)
		server.SetRequestLogging(false)
		options = append(options, WithBucket(bucket))
		location = "s3://table-test"
	}
	id, err := identity.New()
	require.NoError(b, err)
	location = strings.TrimRight(location, "/") + "/replication-" + id
	b.Logf("replication-%s (%d rows, %d writers)", id, rows, writers)

	ctx := b.Context()
	var calls storetest.Calls
	type totals struct {
		elapsed                 time.Duration
		requests, read, written int64
	}
	phases := make(map[string]*totals)
	measure := func(name string, run func()) {
		calls.Requests.Store(0)
		calls.Read.Store(0)
		calls.Written.Store(0)
		start := time.Now()
		run()
		elapsed := time.Since(start)
		if phases[name] == nil {
			phases[name] = new(totals)
		}
		t := phases[name]
		t.elapsed += elapsed
		t.requests += calls.Requests.Load()
		t.read += calls.Read.Load()
		t.written += calls.Written.Load()
	}
	round := func() {
		b.StopTimer()
		tableID, err := identity.New()
		require.NoError(b, err)
		stores := make([]*Store, writers+1)
		tables := make([]*Table, writers)
		for i := range stores {
			store, err := New(location, options...)
			require.NoError(b, err)
			defer func() { assert.NoError(b, store.Close(ctx)) }()
			stores[i] = store
			store.storage = calls.Count(store.storage)
			if i < writers {
				tables[i], err = store.Open(ctx, tableID, Schema{"i": "REAL"})
				require.NoError(b, err)
			}
		}
		b.StartTimer()
		measure("publish", func() {
			var group sync.WaitGroup
			errs := make([]error, writers)
			for i, table := range tables {
				group.Go(func() {
					for n := i; n < rows; n += writers {
						_, receipt := table.Insert(ctx, func(r *Row) error { return r.Set("i", n) })
						if receipt.err != nil {
							errs[i] = receipt.err
							return
						}
						if (n/writers+1)%2048 == 0 {
							if errs[i] = stores[i].Flush(ctx); errs[i] != nil {
								return
							}
						}
					}
					errs[i] = stores[i].Flush(ctx)
				})
			}
			group.Wait()
			for _, err := range errs {
				require.NoError(b, err)
			}
		})
		measure("converge", func() {
			for _, table := range tables {
				require.NoError(b, table.Refresh(ctx))
				require.Equal(b, rows, table.Stats().Rows)
			}
		})
		measure("idle", func() { require.NoError(b, tables[0].Refresh(ctx)) })
		measure("checkpoint", func() {
			require.NoError(b, tables[0].runActive(ctx, tables[0].compact))
		})
		var reader *Table
		measure("cold", func() {
			reader, err = stores[writers].Open(ctx, tableID, nil)
			require.NoError(b, err)
			require.Equal(b, rows, reader.Stats().Rows)
		})
		var id string
		for row, err := range reader.Each(ctx) {
			require.NoError(b, err)
			id = row.ID()
			break
		}
		_, receipt := tables[0].Write(ctx, id, func(row *Row) error { return row.Set("i", -1) })
		require.NoError(b, receipt.Wait())
		measure("incremental", func() {
			require.NoError(b, tables[0].runActive(ctx, tables[0].compact))
		})
		measure("refresh", func() { require.NoError(b, reader.Refresh(ctx)) })
		row, err := reader.Read(ctx, id)
		require.NoError(b, err)
		value, ok := row.Get[int]("i")
		require.True(b, ok)
		require.Equal(b, -1, value)
		b.StopTimer()
	}
	for b.Loop() {
		round()
		b.StartTimer()
	}
	for name, t := range phases {
		b.ReportMetric(float64(t.elapsed)/float64(b.N)/1e6, name+"-ms/op")
		b.ReportMetric(float64(t.requests)/float64(b.N), name+"-calls/op")
		b.ReportMetric(float64(t.read)/float64(b.N), name+"-read-B/op")
		b.ReportMetric(float64(t.written)/float64(b.N), name+"-write-B/op")
	}
}

type failingFinalization struct {
	objectStore
	cancel context.CancelFunc
	calls  int
}

func (s *failingFinalization) List(ctx context.Context, _ string) ([]fs.DirEntry, error) {
	s.calls++
	if s.calls == 1 {
		return nil, fs.ErrPermission
	}
	s.cancel()
	return nil, ctx.Err()
}

func TestCloseCheckpoint(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/close-checkpoint", WithBucket(bucket), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	for _, id := range []string{"one", "two"} {
		items := mustOpen(ctx, t, store, id, testSchema())
		_, receipt := writeValues(t, items, ctx, "", nil)
		require.NoError(t, receipt.Wait())
	}
	// Fail the first checkpoint, then cancel the second, in either table order.
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	objects := &failingFinalization{objectStore: store.storage, cancel: cancel}
	store.storage = objects
	err := store.Close(request)
	store.storage = objects.objectStore
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, storeClosing, store.state.Load())
	require.NoError(t, store.Close(ctx))
}

func TestCloseDuringWrite(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/close-write", WithBucket(bucket))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	entered, release := make(chan struct{}), make(chan struct{})
	written := make(chan Receipt, 1)
	go func() {
		_, r := items.Write(ctx, "", func(*Row) error {
			close(entered)
			<-release
			return nil
		})
		written <- r
	}()
	<-entered
	request, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- store.Close(request) }()
	select {
	case err := <-closed:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Error("Close waited for the write callback past its deadline")
	}
	close(release)
	receipt := <-written
	require.NoError(t, store.Close(ctx))
	require.NoError(t, receipt.Wait())
}

// BenchmarkCatalog measures the whole lifecycle of a fresh table. Each round
// reopens a checkpoint and changes one 8-byte score per thousand rows by default.
func BenchmarkCatalog(b *testing.B) {
	n := benchmarkSize(b, "TABLE_BENCH_ROWS", 1000)
	changed := benchmarkSize(b, "TABLE_BENCH_CHANGES", max(1, n/1000))
	require.LessOrEqual(b, changed, n)
	ctx := b.Context()
	totals := make(map[string]float64)
	for b.Loop() {
		server := mock.New("table-test", "us-east-1")
		bucket := testBucketAt(server.URL())
		server.SetRequestLogging(false)
		calls := new(storetest.Calls)
		open := func() *Store {
			s := mustStore(b, "s3://table-test/catalog", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			s.storage = calls.Count(s.storage)
			return s
		}
		writer := open()
		items := mustOpen(ctx, b, writer, "items", Schema{scoreField: realType, nameField: textType})
		calls.Written.Store(0)
		start := time.Now()
		ids := seedCatalog(b, items, n, changed)
		totals["ingest-ms"] += float64(time.Since(start)) / 1e6
		totals["segment-B/row"] += float64(calls.Written.Load()) / float64(n)
		start = time.Now()
		require.NoError(b, writer.Close(ctx))
		totals["checkpoint-ms"] += float64(time.Since(start)) / 1e6
		require.True(b, server.ObjectExists(items.key("checkpoint.bin")))
		require.Empty(b, server.ListObjects(items.key("segments")+"/"))
		totals["stored-B/row"] += float64(storedBytes(server)) / float64(n)

		reader := open()
		t := coldCatalog(b, reader, n, calls, totals)
		measureSparse(b, t, ids, calls, totals)
		require.NoError(b, reader.Close(ctx))
		verifyCatalog(b, open(), ids)
		server.Close()
	}
	for name, total := range totals {
		b.ReportMetric(total/float64(b.N), name)
	}
	b.ReportMetric(float64(n*b.N)*1000/totals["ingest-ms"], "rows/s")
}

func coldCatalog(b *testing.B, reader *Store, n int, calls *storetest.Calls, totals map[string]float64) *Table {
	ctx := b.Context()
	calls.Read.Store(0)
	before := liveHeap()
	start := time.Now()
	t := mustOpen(ctx, b, reader, "items", nil)
	totals["cold-ms"] += float64(time.Since(start)) / 1e6
	totals["cold-B"] += float64(calls.Read.Load())
	totals["heap-B/row"] += float64(liveHeap()-before) / float64(n)
	require.Equal(b, n, t.Stats().Rows)
	return t
}

func verifyCatalog(b *testing.B, check *Store, ids []string) {
	ctx := b.Context()
	reopened := mustOpen(ctx, b, check, "items", nil)
	for _, id := range ids {
		row, err := reopened.Read(ctx, id)
		require.NoError(b, err)
		v, ok := row.Get[int](scoreField)
		require.True(b, ok && v == -1)
	}
	require.NoError(b, check.Close(ctx))
}

func measureSparse(b *testing.B, t *Table, ids []string, calls *storetest.Calls, totals map[string]float64) {
	ctx := b.Context()
	calls.Written.Store(0)
	for i, id := range ids {
		_, r := t.Write(ctx, id, func(row *Row) error { return row.Set(scoreField, -1) })
		require.NoError(b, r.err)
		if (i+1)%2048 == 0 {
			require.NoError(b, t.store.Flush(ctx))
		}
	}
	require.NoError(b, t.store.Flush(ctx))
	upload := calls.Written.Swap(0)
	calls.Read.Store(0)
	start := time.Now()
	require.NoError(b, t.runActive(ctx, t.compact))
	totals["sparse-ms"] += float64(time.Since(start)) / 1e6
	totals["sparse-upload-B"] += float64(upload)
	totals["sparse-rewrite-B"] += float64(calls.Written.Load())
	totals["sparse-read-B"] += float64(calls.Read.Load())
	totals["write-amp"] += float64(upload+calls.Written.Load()) / float64(8*len(ids))
}

func seedCatalog(b *testing.B, items *Table, n, changed int) []string {
	ids := make([]string, 0, changed)
	ctx := b.Context()
	for i := range n {
		r, receipt := items.Insert(ctx, func(r *Row) error {
			if err := r.Set(nameField, "item-"+strconv.Itoa(i)); err != nil {
				return err
			}
			return r.Set(scoreField, i)
		})
		if receipt.err != nil {
			b.Fatal(receipt.err)
		}
		if i%(n/changed) == 0 && len(ids) < changed {
			ids = append(ids, r.ID())
		}
		if (i+1)%1024 == 0 {
			require.NoError(b, items.store.Flush(ctx))
		}
	}
	require.NoError(b, items.store.Flush(ctx))
	return ids
}

func storedBytes(s *mock.Server) int64 {
	var total int64
	for _, key := range s.ListObjects("") {
		obj, _ := s.GetObject(key)
		total += int64(len(obj.Content))
	}
	return total
}

func liveHeap() int64 {
	// The first collection moves pooled buffers to the victim cache.
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func TestSegmentAtomic(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/segment-atomic", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	first := mutation{
		ID: "valid-row", Stamp: stamp{Physical: 1, Actor: "a"}, Existence: existenceVisible,
		Field: nameField, Value: cell{Type: column.Text, Text: validName},
	}
	second := mutation{
		ID: "bad/row", Stamp: stamp{Physical: 2, Actor: "b"}, Existence: existenceVisible,
		Field: scoreField, Value: cell{Type: column.Real, Number: 2},
	}
	key := "segment-atomic/tables/items/segments/atomic.bin"
	data, err := codec.Pack(objectSegment, segment{ID: "atomic", SchemaHash: table.hash, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)

	assert.Error(t, table.Refresh(ctx))
	_, err = table.Read(ctx, "valid-row")
	assert.ErrorIs(t, err, ErrNotFound)
	assert.NotContains(t, table.known, "atomic.bin")

	second.ID = "valid-row"
	data, err = codec.Pack(objectSegment, segment{ID: "atomic", SchemaHash: table.hash, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)
	require.NoError(t, table.Refresh(ctx))
	mustRead(ctx, t, table, "valid-row")
	assert.Contains(t, table.known, "atomic.bin")
	require.NoError(t, store.Close(ctx))
}

func TestResourceLimits(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{
		WithBucket(bucket), WithFlushInterval(time.Hour), WithMaxBatchBytes(200),
		WithPending(16, 8192), WithStorePending(20, 16384),
		WithMaxValueBytes(4), WithMaxObjectBytes(512),
	}
	store := mustStore(t, "s3://table-test/resource-limits", opts...)
	table := mustOpen(ctx, t, store, "items", Schema{nameField: textType})
	_, rejected := table.Write(ctx, "", func(row *Row) error { return row.Set(nameField, "12345") })
	assert.ErrorIs(t, rejected.Wait(), ErrTooLarge)
	assert.Empty(t, table.records)

	var receipts []Receipt
	for i := range 8 {
		_, receipt := table.Write(ctx, "", func(row *Row) error {
			return row.Set(nameField, fmt.Sprintf("r%d", i))
		})
		require.NoError(t, receipt.err)
		receipts = append(receipts, receipt)
	}
	require.NoError(t, store.Flush(ctx))
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait())
	}
	segments := server.ListObjects("resource-limits/tables/items/segments/")
	assert.Greater(t, len(segments), 1)
	for _, key := range segments {
		object, ok := server.GetObject(key)
		require.True(t, ok)
		assert.LessOrEqual(t, int64(len(object.Content)), store.options.MaxBatchBytes)
	}

	server.PutObject("resource-limits/tables/items/segments/oversized.bin", make([]byte, store.options.MaxObjectBytes+1))
	_, err := store.storage.Read(ctx, "resource-limits/tables/items/segments/oversized.bin")
	assert.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, store.Close(ctx))
}

// Only the mutation belongs on disk. Queue metadata is local to this process.
func TestQueuedSegment(t *testing.T) {
	const segmentID = "wire-compatibility"
	writes := []mutation{
		{ID: "row1", Stamp: stamp{Physical: 123, Logical: 2, Actor: "peer"}, Existence: existenceVisible, Field: nameField, Value: cell{Type: column.Text, Text: "Ada"}},
		{ID: "row2", Values: map[string]cell{scoreField: {Type: column.Integer, Integer: -1}}},
		{ID: "row3", Existence: existenceDeleted},
	}
	items := make([]queued, len(writes))
	for i, m := range writes {
		items[i] = queued{Mutation: m, size: 123, done: make(chan struct{})}
		items[i].pos.Index = uint64(i + 1)
	}
	want, err := codec.Pack(objectSegment, segment{ID: segmentID, SchemaHash: 123, Mutations: writes})
	require.NoError(t, err)
	seg := segmentOf[queued]{ID: segmentID, SchemaHash: 123, Mutations: items}
	for name, estimate := range map[string]int64{"undersized": 0, "reserved": int64(len(writes)) * 123} {
		t.Run(name, func(t *testing.T) {
			got, err := seg.Encode(estimate)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func FuzzObjectUnpack(f *testing.F) {
	data, err := codec.Pack(objectSegment, segment{ID: "seed"})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded segment
		if err := codec.Unpack(objectSegment, data, &decoded); err == nil {
			require.NoError(t, codec.Validate(objectSegment, data))
		}
	})
}

func TestVersionMultipart(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	for i := range 20 {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.EqualValues(t, i+1, pin(t, items))
	}
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	require.Greater(t, root.Index.Parts, uint32(1))
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	for i := range 20 {
		n, err := historical(t, peer, Version(i+1)).Count(ctx)
		require.NoError(t, err)
		require.Equal(t, i+1, n)
	}
}
