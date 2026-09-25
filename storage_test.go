package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSyncError(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "tests")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	row, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, receipt.Wait(waitCtx), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Sync(waitCtx), context.DeadlineExceeded)
	cancel()
	id := row.ID()
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, store.Sync(ctx))

	other, err := New(bucket, "tests")
	require.NoError(t, err)
	reloaded, err := other.Open(ctx, "items")
	require.NoError(t, err)
	record, ok, err := reloaded.Read(ctx, id)
	require.NoError(t, err)
	assert.True(t, ok)
	_, ok = record.Get[string]("name")
	assert.False(t, ok)
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCloseRetry(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "close-retry")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, receipt.Wait(waitCtx), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(waitCtx), context.DeadlineExceeded)
	cancel()
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait(ctx))
	assert.NoError(t, store.Close(ctx))
}

func TestCloseAdmission(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "close")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	const n = 256
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	ids := make([]string, 0, n)
	receipts := make([]*Receipt, 0, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			row, receipt, err := table.Write(ctx, "", func(*Row) error { return nil })
			if err != nil {
				return
			}
			mu.Lock()
			ids = append(ids, row.ID())
			receipts = append(receipts, receipt)
			mu.Unlock()
		}()
	}
	close(start)
	require.NoError(t, store.Close(ctx))
	wg.Wait()
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait(context.Background()))
	}

	other, err := New(bucket, "close")
	require.NoError(t, err)
	reloaded, err := other.Open(ctx, "items")
	require.NoError(t, err)
	seen := 0
	for range reloaded.Each(ctx) {
		seen++
	}
	assert.Equal(t, len(ids), seen)
}

func TestRetryDrain(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "retry-drain", Options{FlushInterval: time.Hour})
	require.NoError(t, err)

	const tableCount = maxUploads * 2
	tables := make([]*Table, tableCount)
	receipts := make([]*Receipt, tableCount)
	for i := range tables {
		tables[i], err = store.Create(ctx, fmt.Sprintf("items-%d", i), testSchema())
		require.NoError(t, err)
		_, receipts[i], err = tables[i].Write(ctx, "", func(row *Row) error {
			return row.Set("score", i)
		})
		require.NoError(t, err)
	}

	var flush sync.WaitGroup
	flush.Add(tableCount)
	for _, table := range tables {
		go func() {
			defer flush.Done()
			table.flush()
		}()
	}
	flush.Wait()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait(waitCtx))
	}
	require.NoError(t, store.Close(ctx))
}

func TestConcurrentLifecycle(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New(bucket, "concurrent-shutdown")
	require.NoError(t, err)
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"score": 0})
	require.NoError(t, receipt.Wait(ctx))
	readerStore, err := New(bucket, "concurrent-shutdown")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)

	const writers, updates = 4, 20
	start := make(chan struct{})
	continueWrites := make(chan struct{})
	firstWrites := make(chan struct{}, writers)
	stopRefresh := make(chan struct{})
	refreshErrs := make(chan error, 1)
	var writerWG sync.WaitGroup
	var receiptMu sync.Mutex
	receipts := make([]*Receipt, 0, writers*updates+1)
	receipts = append(receipts, receipt)
	var successful int
	for range writers {
		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			<-start
			for i := 0; i < updates; i++ {
				_, next, err := writer.Write(ctx, row.ID(), func(row *Row) error {
					value, ok := row.Get[int]("score")
					if !ok {
						return ErrInvalidValue
					}
					return row.Set("score", value+1)
				})
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					refreshErrs <- err
					return
				}
				receiptMu.Lock()
				receipts = append(receipts, next)
				successful++
				receiptMu.Unlock()
				if i == 0 {
					firstWrites <- struct{}{}
					<-continueWrites
				}
			}
		}()
	}
	close(start)
	for range writers {
		select {
		case <-firstWrites:
		case err := <-refreshErrs:
			t.Fatalf("first concurrent write: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("writers did not reach the synchronization barrier")
		}
	}
	refreshing := make(chan struct{})
	var refreshWG sync.WaitGroup
	refreshWG.Add(1)
	go func() {
		defer refreshWG.Done()
		for {
			select {
			case <-stopRefresh:
				return
			default:
			}
			if err := reader.Refresh(ctx); err != nil {
				select {
				case refreshErrs <- err:
				default:
				}
				return
			}
			select {
			case refreshing <- struct{}{}:
			default:
			}
			time.Sleep(time.Millisecond)
		}
	}()
	<-refreshing
	syncStarted := make(chan struct{})
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		close(syncStarted)
		for {
			err := writerStore.Sync(ctx)
			if errors.Is(err, ErrClosed) {
				return
			}
			if err != nil {
				select {
				case refreshErrs <- err:
				default:
				}
				return
			}
			select {
			case <-stopRefresh:
				return
			default:
			}
		}
	}()
	<-syncStarted
	close(continueWrites)
	closeDone := make(chan error, 1)
	go func() { closeDone <- writerStore.Close(ctx) }()
	writerWG.Wait()
	require.NoError(t, <-closeDone)
	close(stopRefresh)
	refreshWG.Wait()
	<-syncDone
	select {
	case err := <-refreshErrs:
		if !errors.Is(err, ErrClosed) {
			require.NoError(t, err)
		}
	default:
	}
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait(ctx))
	}
	require.NoError(t, reader.Refresh(ctx))
	local, found, err := writer.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	localScore, ok := local.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, successful, localScore)
	remote, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	remoteScore, ok := remote.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, localScore, remoteScore)
	require.NoError(t, readerStore.Close(ctx))
}

func TestPendingLimit(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "limit")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	for i := 0; i < maxPending; i++ {
		_, _, err := table.Write(ctx, "", func(*Row) error { return nil })
		require.NoError(t, err)
	}
	_, _, err = table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrBackpressure)
	server.DisableErrorSimulation()
	require.NoError(t, store.Sync(ctx))
}

func TestStorageSchemaObjects(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	valid, err := codec.Pack(objectSchema, diskSchemaFor(schema))
	require.NoError(t, err)
	server.PutObject("legacy/tables/items/schema.bin", valid)
	store, err := New(bucket, "legacy")
	require.NoError(t, err)
	table, err := store.Open(ctx, "items")
	require.NoError(t, err)
	assert.Equal(t, "items", table.ID())

	bad, err := codec.Pack(objectSchema, diskSchemaFor(schema))
	require.NoError(t, err)
	bad[10]++
	server.PutObject("bad/tables/items/schema.bin", bad)
	badStore, err := New(bucket, "bad")
	require.NoError(t, err)
	_, err = badStore.Open(ctx, "items")
	assert.Error(t, err)

	assert.NoError(t, store.Close(ctx))
}

func TestCreateAtomic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
	}{
		{name: "matching", schema: testSchema()},
		{name: "conflicting", schema: Schema{"other": {Type: TypeText}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, bucket := testBucket(t)
			transport := &createBarrier{base: http.DefaultTransport, arrived: make(chan struct{}), release: make(chan struct{})}
			bucket.Client = &http.Client{Transport: transport}
			stores := make([]*Store, 2)
			for i := range stores {
				var err error
				stores[i], err = New(bucket, "atomic")
				require.NoError(t, err)
			}

			type result struct {
				err error
			}
			results := make(chan result, 2)
			for i, store := range stores {
				schema := testSchema()
				if i == 1 {
					schema = tc.schema
				}
				go func(store *Store, schema Schema) {
					_, err := store.Create(context.Background(), "items", schema)
					results <- result{err: err}
				}(store, schema)
			}

			for range 2 {
				select {
				case <-transport.arrived:
				case <-time.After(5 * time.Second):
					t.Fatal("both creators did not reach conditional write")
				}
			}
			close(transport.release)

			var created, exists int
			for range 2 {
				got := <-results
				switch {
				case got.err == nil:
					created++
				case errors.Is(got.err, ErrExists):
					exists++
				default:
					t.Errorf("Create returned %v", got.err)
				}
			}
			assert.Equal(t, 1, created)
			assert.Equal(t, 1, exists)
			for _, store := range stores {
				assert.NoError(t, store.Close(context.Background()))
			}
		})
	}
}

func TestAcceptedRetry(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "accepted-retry")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	store.newSegmentID = func() (string, error) {
		return "", errors.New("temporary ID failure")
	}
	first, receipt := writeValues(t, table, ctx, "", nil)
	table.mu.Lock()
	table.timer.Stop()
	table.timer = nil
	table.mu.Unlock()
	table.flush()
	assert.Equal(t, 1, table.pending)

	var id uint32
	store.newSegmentID = func() (string, error) {
		id++
		return fmt.Sprintf("retry-%d", id), nil
	}
	second, _ := writeValues(t, table, ctx, "", nil)
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, receipt.Wait(context.Background()))

	store.encodeSegment = func(segment) ([]byte, error) {
		return nil, errors.New("temporary encoding failure")
	}
	third, receipt := writeValues(t, table, ctx, "", nil)
	table.mu.Lock()
	table.timer.Stop()
	table.timer = nil
	table.mu.Unlock()
	table.flush()
	assert.Equal(t, 1, table.pending)
	store.encodeSegment = nil
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, receipt.Wait(context.Background()))

	readerStore, err := New(bucket, "accepted-retry")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	for _, row := range []Row{first, second, third} {
		_, found, err := reader.Read(ctx, row.ID())
		require.NoError(t, err)
		assert.True(t, found, "accepted row %q was lost", row.ID())
	}
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestReceiptDurable(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "response-loss")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	transport := &responseLossTransport{
		base:    http.DefaultTransport,
		entered: make(chan struct{}),
		release: make(chan struct{}),
		lost:    make(chan struct{}),
	}
	bucket.Client = &http.Client{Transport: transport}

	row, receipt := writeValues(t, table, ctx, "", nil)
	select {
	case <-transport.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not start")
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, receipt.Wait(waitCtx), context.DeadlineExceeded)
	assert.Nil(t, receipt.result.Load())
	cancel()
	close(transport.release)
	select {
	case <-transport.lost:
	case <-time.After(5 * time.Second):
		t.Fatal("mock S3 response was not lost")
	}
	assert.Len(t, server.ListObjects("response-loss/tables/items/segments/"), 1)

	waitCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
	require.NoError(t, receipt.Wait(waitCtx))
	require.NoError(t, store.Sync(waitCtx))
	cancel()
	readerStore, err := New(bucket, "response-loss")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	_, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	assert.True(t, found)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestQueueDeadline(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "queue-deadline")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	objects := &stalledObjects{
		objectStore: store.storage,
		entered:     make(chan struct{}, maxUploads),
		release:     make(chan struct{}),
	}
	store.storage = objects
	receipts := make([]*Receipt, 0, maxUploads*2+1)
	flushDone := make(chan struct{})
	for i := 0; i < maxUploads*2+1; i++ {
		_, receipt, err := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", fmt.Sprintf("row-%d", i))
		})
		require.NoError(t, err)
		receipts = append(receipts, receipt)
		table.mu.Lock()
		if table.timer != nil {
			table.timer.Stop()
			table.timer = nil
		}
		table.mu.Unlock()
		if i == maxUploads*2 {
			go func() {
				table.flush()
				close(flushDone)
			}()
		} else {
			table.flush()
		}
	}

	for range maxUploads {
		select {
		case <-objects.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("upload workers did not stall")
		}
	}
	select {
	case <-flushDone:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("full upload queue blocked flush")
	}

	deadline, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, store.Sync(deadline), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(deadline), context.DeadlineExceeded)
	cancel()
	close(objects.release)
	require.NoError(t, store.Close(ctx))
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait(ctx))
	}
	assert.Zero(t, table.pending)
}

func TestStorageContext(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "storage-context")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	transport := &stalledTransport{entered: make(chan struct{}, 1)}
	bucket.Client = &http.Client{Transport: transport}

	readCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, err = bucket.OpenContext(readCtx, "storage-context/tables/items/schema.bin")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Len(t, transport.entered, 1)
	<-transport.entered
	cancel()

	listCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	var count int
	for entry, err := range bucket.List(listCtx, "storage-context/tables/items/segments") {
		assert.Nil(t, entry)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		count++
	}
	assert.Equal(t, 1, count)
	assert.Len(t, transport.entered, 1)
	<-transport.entered
	cancel()
	bucket.Client = nil

	writeCtx, cancel := context.WithCancel(ctx)
	_, receipt, err := table.Write(writeCtx, "", func(*Row) error { return nil })
	require.NoError(t, err)
	cancel()
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	require.NoError(t, receipt.Wait(waitCtx))
	cancel()
	require.NoError(t, store.Close(ctx))
}

func TestSegmentAtomic(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "segment-atomic")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	first := mutation{
		ID: "valid-row", Stamp: stamp{Physical: 1, Actor: "a"}, SetExist: true, Exists: true,
		Field: "name", Value: stampedValue{Stamp: stamp{Physical: 1, Actor: "a"}, Value: cell{Type: TypeText, Text: "valid"}},
	}
	second := mutation{
		ID: "bad/row", Stamp: stamp{Physical: 2, Actor: "b"}, SetExist: true, Exists: true,
		Field: "score", Value: stampedValue{Stamp: stamp{Physical: 2, Actor: "b"}, Value: cell{Type: TypeNumber, Number: 2}},
	}
	key := "segment-atomic/tables/items/segments/atomic.bin"
	data, err := codec.Pack(objectSegment, segment{Version: formatVersion, ID: "atomic", SchemaHash: table.hash, CreatedAt: 1, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)

	assert.Error(t, table.Refresh(ctx))
	_, found, err := table.Read(ctx, "valid-row")
	require.NoError(t, err)
	assert.False(t, found)
	assert.NotContains(t, table.known, "atomic.bin")

	second.ID = "valid-row"
	data, err = codec.Pack(objectSegment, segment{Version: formatVersion, ID: "atomic", SchemaHash: table.hash, CreatedAt: 1, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)
	require.NoError(t, table.Refresh(ctx))
	_, found, err = table.Read(ctx, "valid-row")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Contains(t, table.known, "atomic.bin")
	require.NoError(t, store.Close(ctx))
}

func TestSegmentFields(t *testing.T) {
	table := &Table{hash: 1, fields: map[string]Field{
		"name":  {Type: TypeText},
		"score": {Type: TypeNumber},
	}}
	marker := stamp{Physical: 1, Actor: "actor"}
	valid := mutation{
		ID: "row", Stamp: marker, Field: "name",
		Value: stampedValue{Stamp: marker, Value: cell{Type: TypeText, Text: "value"}},
	}
	segmentFor := func(m mutation) segment {
		return segment{Version: formatVersion, ID: "segment", SchemaHash: table.hash, CreatedAt: 1, Mutations: []mutation{m}}
	}
	require.NoError(t, table.validateSegment(segmentFor(valid)))

	cases := map[string]func(*mutation){
		"row ID":        func(m *mutation) { m.ID = "bad/id" },
		"field ID":      func(m *mutation) { m.Field = "missing" },
		"value type":    func(m *mutation) { m.Value.Value.Type = TypeNumber },
		"value payload": func(m *mutation) { m.Value.Value.Number = 3 },
		"timestamp":     func(m *mutation) { m.Value.Stamp.Logical++ },
		"zero clock":    func(m *mutation) { m.Stamp.Physical = 0; m.Value.Stamp.Physical = 0 },
		"missing actor": func(m *mutation) { m.Stamp.Actor = ""; m.Value.Stamp.Actor = "" },
		"non-finite":    func(m *mutation) { m.Field = "score"; m.Value.Value = cell{Type: TypeNumber, Number: math.NaN()} },
		"two forms": func(m *mutation) {
			m.Values = map[string]stampedValue{"score": {Stamp: marker, Value: cell{Type: TypeNumber, Number: 1}}}
		},
		"no operation": func(m *mutation) { m.SetExist = false; m.Field = ""; m.Value = stampedValue{} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			m := valid
			mutate(&m)
			assert.ErrorIs(t, table.validateSegment(segmentFor(m)), ErrInvalidSegment)
		})
	}
}

func TestResourceLimits(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	opts := Options{
		FlushInterval: time.Hour, MaxBatchBytes: 200, MaxPendingWrites: 16,
		MaxPendingBytes: 8192, MaxStorePendingWrites: 20,
		MaxStorePendingBytes: 16384, MaxValueBytes: 4, MaxObjectBytes: 512,
	}
	store, err := New(bucket, "resource-limits", opts)
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", Schema{"name": {Type: TypeText}})
	require.NoError(t, err)
	_, _, err = table.Write(ctx, "", func(row *Row) error { return row.Set("name", "12345") })
	assert.ErrorIs(t, err, ErrTooLarge)
	assert.Empty(t, table.records)

	var receipts []*Receipt
	for i := range 8 {
		_, receipt, err := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", fmt.Sprintf("r%d", i))
		})
		require.NoError(t, err)
		receipts = append(receipts, receipt)
	}
	require.NoError(t, store.Sync(ctx))
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait(ctx))
	}
	segments := server.ListObjects("resource-limits/tables/items/segments/")
	assert.Greater(t, len(segments), 1)
	for _, key := range segments {
		object, ok := server.GetObject(key)
		require.True(t, ok)
		assert.LessOrEqual(t, int64(len(object.Content)), opts.MaxBatchBytes)
	}

	server.PutObject("resource-limits/tables/items/segments/oversized.bin", make([]byte, opts.MaxObjectBytes+1))
	_, err = store.storage.read(ctx, "resource-limits/tables/items/segments/oversized.bin")
	assert.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, store.Close(ctx))
}

func TestBatchSizeFlush(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "batch-size", Options{FlushInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	_, first, err := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, err)
	table.mu.Lock()
	firstBytes := table.queue[0].bytes
	table.options.MaxBatchBytes = 2*firstBytes + 128
	table.mu.Unlock()
	_, second, err := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, err)
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	err = second.Wait(waitCtx)
	cancel()
	if err != nil {
		require.NoError(t, store.Close(ctx))
		t.Fatalf("size threshold did not flush the batch: %v", err)
	}
	require.NoError(t, first.Wait(ctx))
	assert.NotEmpty(t, server.ListObjects("batch-size/tables/items/segments/"))
	require.NoError(t, store.Close(ctx))
}

func BenchmarkBatchIntervals(b *testing.B) {
	for _, interval := range []time.Duration{time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond} {
		b.Run(interval.String(), func(b *testing.B) {
			server, bucket := testBucket(b)
			store, err := New(bucket, "batch-interval", Options{FlushInterval: interval})
			if err != nil {
				b.Fatal(err)
			}
			table, err := store.Create(context.Background(), "items", testSchema())
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _, err := table.Write(ctx, "", func(row *Row) error { return row.Set("score", i) })
				if err != nil {
					b.Fatal(err)
				}
				if (i+1)%128 == 0 {
					if err := store.Sync(ctx); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			if err := store.Sync(ctx); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(len(server.ListObjects("batch-interval/tables/items/segments/")))/float64(b.N), "segments/write")
			if err := store.Close(ctx); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func TestPendingLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := Options{FlushInterval: time.Hour, MaxPendingWrites: 2, MaxStorePendingWrites: 3}
	store, err := New(bucket, "pending-limits", opts)
	require.NoError(t, err)
	first, err := store.Create(ctx, "first", testSchema())
	require.NoError(t, err)
	second, err := store.Create(ctx, "second", testSchema())
	require.NoError(t, err)
	for range 2 {
		_, _, err := first.Write(ctx, "", func(*Row) error { return nil })
		require.NoError(t, err)
	}
	_, _, err = first.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrBackpressure)
	_, _, err = second.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, err)
	_, _, err = second.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrBackpressure)
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestPendingBytes(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "pending-bytes", Options{MaxPendingBytes: 1, MaxStorePendingBytes: 1})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	_, _, err = table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrBackpressure)
	assert.Empty(t, table.records)
	assert.Zero(t, store.pendingWrites)
	assert.Zero(t, store.pendingBytes)
	require.NoError(t, store.Close(ctx))
}

func TestWriteNoop(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "noop", Options{FlushInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "same"})
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, receipt.Wait(ctx))
	baseline := len(server.ListObjects("noop/tables/items/segments/"))

	unchanged, receipt, err := table.Write(ctx, row.ID(), func(*Row) error { return nil })
	require.NoError(t, err)
	assert.Nil(t, receipt)
	assert.Equal(t, row.ID(), unchanged.ID())
	value, ok := unchanged.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "same", value)
	require.NoError(t, store.Sync(ctx))
	assert.Equal(t, baseline, len(server.ListObjects("noop/tables/items/segments/")))

	_, receipt, err = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("name", "same") })
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.NoError(t, store.Sync(ctx))
	assert.Equal(t, baseline+1, len(server.ListObjects("noop/tables/items/segments/")))

	_, receipt, err = table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.NoError(t, store.Sync(ctx))
	assert.Equal(t, baseline+2, len(server.ListObjects("noop/tables/items/segments/")))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointReplay(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "checkpoint")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "before", "score": 1})
	require.NoError(t, receipt.Wait(ctx))
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait(ctx))
	_, err = table.Delete(ctx, hidden.ID())
	require.NoError(t, err)
	require.NoError(t, store.Sync(ctx))

	controlStore, err := New(bucket, "checkpoint-control")
	require.NoError(t, err)
	control, err := controlStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	copySegments := func() {
		for _, key := range server.ListObjects("checkpoint/tables/items/segments/") {
			object, ok := server.GetObject(key)
			require.True(t, ok)
			server.PutObject("checkpoint-control"+strings.TrimPrefix(key, "checkpoint"), object.Content)
		}
	}
	copySegments()
	control, err = controlStore.Open(ctx, "items")
	require.NoError(t, err)

	require.NoError(t, table.Checkpoint(ctx))
	_, receipt, err = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(ctx))
	_, err = table.Restore(ctx, hidden.ID())
	require.NoError(t, err)
	require.NoError(t, store.Sync(ctx))
	copySegments()
	require.NoError(t, control.Refresh(ctx))

	restoredStore, err := New(bucket, "checkpoint")
	require.NoError(t, err)
	restored, err := restoredStore.Open(ctx, "items")
	require.NoError(t, err)
	assert.Equal(t, control.records, restored.records)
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
	store, err := New(bucket, "checkpoint-optimistic", Options{FlushInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, receipt.Wait(ctx))
	_, optimistic, err := table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, err)
	require.NoError(t, table.Checkpoint(ctx))

	readerStore, err := New(bucket, "checkpoint-optimistic")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	read, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	value, ok := read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 1, value)

	require.NoError(t, store.Sync(ctx))
	require.NoError(t, optimistic.Wait(ctx))
	require.NoError(t, reader.Refresh(ctx))
	read, found, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	value, ok = read.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, 2, value)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointPruneCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "checkpoint-prune")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "kept"})
	require.NoError(t, receipt.Wait(ctx))
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait(ctx))
	_, err = table.Delete(ctx, hidden.ID())
	require.NoError(t, err)
	require.NoError(t, store.Sync(ctx))
	require.NoError(t, table.Checkpoint(ctx))
	checkpoint, found, err := table.readCheckpoint(ctx)
	require.NoError(t, err)
	require.True(t, found)
	covered := append([]string(nil), checkpoint.Coverage...)
	coveredSet := make(map[string]struct{}, len(covered))
	for _, name := range covered {
		coveredSet[name] = struct{}{}
	}

	_, receipt, err = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 9) })
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(ctx))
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

	readerStore, err := New(bucket, "checkpoint-prune")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	assert.Len(t, reader.known, len(partial))
	require.NoError(t, table.Prune(ctx))
	remaining := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Equal(t, []string{"checkpoint-prune/tables/items/segments/" + tail}, remaining)

	assert.Len(t, reader.known, len(partial))
	visibleRow, ok, err := reader.Read(ctx, visible.ID())
	require.NoError(t, err)
	require.True(t, ok)
	score, ok := visibleRow.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 9, score)
	_, ok, err = reader.Read(ctx, hidden.ID())
	require.NoError(t, err)
	assert.False(t, ok)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "checkpoint-coverage")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	var ids []string
	for score := range 2 {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait(ctx))
		require.NoError(t, store.Sync(ctx))
	}
	require.NoError(t, table.Checkpoint(ctx))
	checkpoint, found, err := table.readCheckpoint(ctx)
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
	checkpoint, found, err = table.readCheckpoint(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, []string{remaining}, checkpoint.Coverage)
	require.NoError(t, table.Prune(ctx))
	assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))

	for score := 2; score < 10; score++ {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": score})
		ids = append(ids, row.ID())
		require.NoError(t, receipt.Wait(ctx))
		require.NoError(t, store.Sync(ctx))
		require.NoError(t, table.Checkpoint(ctx))
		checkpoint, found, err = table.readCheckpoint(ctx)
		require.NoError(t, err)
		require.True(t, found)
		assert.Len(t, checkpoint.Coverage, 1)
		require.NoError(t, table.Prune(ctx))
		assert.Empty(t, server.ListObjects("checkpoint-coverage/tables/items/segments/"))
	}

	readerStore, err := New(bucket, "checkpoint-coverage")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	for _, id := range ids {
		_, found, err := reader.Read(ctx, id)
		require.NoError(t, err)
		assert.True(t, found)
	}
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

var errInjectedCheckpointCrash = errors.New("injected checkpoint crash")

type failCheckpointReplace struct {
	objectStore
	fail bool
}

func (s *failCheckpointReplace) replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.fail {
		s.fail = false
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.replace(ctx, key, etag, data)
}

type failCheckpointDelete struct {
	objectStore
	deleteBeforeFailure int
	fail                bool
}

func (s *failCheckpointDelete) delete(ctx context.Context, key string) error {
	if s.fail && s.deleteBeforeFailure == 0 {
		s.fail = false
		return errInjectedCheckpointCrash
	}
	if s.fail {
		s.deleteBeforeFailure--
	}
	return s.objectStore.delete(ctx, key)
}

type checkpointReplaceBarrier struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointReplaceBarrier) replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
	return s.objectStore.replace(ctx, key, etag, data)
}

type checkpointListBarrier struct {
	objectStore
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointListBarrier) list(ctx context.Context, key string) ([]fs.DirEntry, error) {
	entries, err := s.objectStore.list(ctx, key)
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
	store, err := New(bucket, "checkpoint-publish-crash")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, table.Checkpoint(ctx))
	pointerBefore, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	oldPointer := append([]byte(nil), pointerBefore.Content...)
	_, receipt, err = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, store.Sync(ctx))

	base := store.storage
	store.storage = &failCheckpointReplace{objectStore: base, fail: true}
	err = table.Checkpoint(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	store.storage = base
	pointerAfter, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	assert.Equal(t, oldPointer, pointerAfter.Content)

	readerStore, err := New(bucket, "checkpoint-publish-crash")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	result, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	score, ok := result.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 2, score)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointConcurrentRebase(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	firstStore, err := New(bucket, "checkpoint-race")
	require.NoError(t, err)
	first, err := firstStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	_, receipt := writeValues(t, first, ctx, "", map[string]any{"score": 1})
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, firstStore.Sync(ctx))
	require.NoError(t, first.Checkpoint(ctx))

	secondStore, err := New(bucket, "checkpoint-race")
	require.NoError(t, err)
	second, err := secondStore.Open(ctx, "items")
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
	writerStore, err := New(bucket, "checkpoint-reader-race")
	require.NoError(t, err)
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New(bucket, "checkpoint-reader-race")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "durable"})
	require.NoError(t, receipt.Wait(ctx))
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
	loaded, found, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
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
	writerStore, err := New(bucket, "refresh-missing")
	require.NoError(t, err)
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New(bucket, "refresh-missing")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	_, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "uncovered"})
	require.NoError(t, receipt.Wait(ctx))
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

var errInjectedRefresh = errors.New("injected refresh failure")

type countRefreshList struct {
	objectStore
	mu           sync.Mutex
	segmentLists int
	fail         bool
}

func (s *countRefreshList) list(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if strings.HasSuffix(key, "/segments") {
		s.mu.Lock()
		s.segmentLists++
		fail := s.fail
		s.mu.Unlock()
		if fail {
			return nil, errInjectedRefresh
		}
	}
	return s.objectStore.list(ctx, key)
}

func (s *countRefreshList) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segmentLists
}

func TestPeriodicRefreshStatus(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New(bucket, "periodic-refresh")
	require.NoError(t, err)
	writer, err := writerStore.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New(bucket, "periodic-refresh", Options{RefreshInterval: 15 * time.Millisecond})
	require.NoError(t, err)
	counting := &countRefreshList{objectStore: readerStore.storage}
	readerStore.storage = counting
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "remote"})
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, writerStore.Sync(ctx))

	deadline := time.After(3 * time.Second)
	for {
		_, found, err := reader.Read(ctx, row.ID())
		require.NoError(t, err)
		if found {
			break
		}
		select {
		case <-deadline:
			t.Fatal("periodic refresh did not load the remote row")
		case <-time.After(5 * time.Millisecond):
		}
	}
	lastSuccess, refreshErr := reader.RefreshStatus()
	assert.False(t, lastSuccess.IsZero())
	assert.NoError(t, refreshErr)
	assert.Positive(t, counting.count())

	counting.mu.Lock()
	counting.fail = true
	counting.mu.Unlock()
	assert.ErrorIs(t, reader.Refresh(ctx), errInjectedRefresh)
	lastSuccess, refreshErr = reader.RefreshStatus()
	assert.False(t, lastSuccess.IsZero())
	assert.ErrorIs(t, refreshErr, errInjectedRefresh)
	counting.mu.Lock()
	counting.fail = false
	counting.mu.Unlock()
	require.NoError(t, reader.Refresh(ctx))
	_, refreshErr = reader.RefreshStatus()
	assert.NoError(t, refreshErr)

	require.NoError(t, readerStore.Close(ctx))
	listCount := counting.count()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, listCount, counting.count())
	require.NoError(t, writerStore.Close(ctx))
}

type stalledTransport struct {
	entered chan struct{}
}

func (s *stalledTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-req.Context().Done()
	return nil, req.Context().Err()
}

type stalledObjects struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

func (s *stalledObjects) write(ctx context.Context, key string, data []byte) error {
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
	return s.objectStore.write(ctx, key, data)
}

type responseLossTransport struct {
	base    http.RoundTripper
	once    sync.Once
	entered chan struct{}
	release chan struct{}
	lost    chan struct{}
}

func (r *responseLossTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/segments/") {
		first := false
		r.once.Do(func() {
			first = true
			close(r.entered)
		})
		if first {
			select {
			case <-r.release:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			res, err := r.base.RoundTrip(req)
			if err == nil {
				res.Body.Close()
				close(r.lost)
				return nil, errors.New("simulated lost response")
			}
			return res, err
		}
	}
	return r.base.RoundTrip(req)
}

type createBarrier struct {
	base    http.RoundTripper
	mu      sync.Mutex
	count   int
	arrived chan struct{}
	release chan struct{}
}

func (b *createBarrier) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/schema") {
		b.mu.Lock()
		b.count++
		barrier := b.count <= 2
		b.mu.Unlock()
		if barrier {
			b.arrived <- struct{}{}
			select {
			case <-b.release:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		}
	}
	return b.base.RoundTrip(req)
}

func TestStorageRefreshErrors(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "refresh-errors")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.NoError(t, table.Refresh(ctx))

	server.PutObject("refresh-errors/tables/items/segments/ignore.txt", []byte("ignore"))
	server.PutObject("refresh-errors/tables/items/segments/nested/file.bin", []byte("ignore"))
	assert.NoError(t, table.Refresh(ctx))

	wrong := segment{Version: formatVersion + 1, ID: "wrong", SchemaHash: table.hash}
	data, err := codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{Version: formatVersion, ID: "wrong", SchemaHash: table.hash + 1}
	data, err = codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{Version: formatVersion, ID: "other", SchemaHash: table.hash}
	data, err = codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	server.PutObject("refresh-errors/tables/items/segments/bad.bin", []byte("bad"))
	assert.Error(t, table.Refresh(ctx))

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, table.Refresh(canceled), context.Canceled)
	assert.NoError(t, store.Close(ctx))
}

func TestStorageQueue(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "queue")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, table.sync(canceled), context.Canceled)

	table.flush()
	item := queued{receipt: newReceipt()}
	table.pending = 1
	table.requeue([]batch{{items: []queued{item}}}, errors.New("failed"))
	assert.Equal(t, 1, table.pending)
	table.mu.Lock()
	assert.Len(t, table.retry, 1)
	table.retry = nil
	table.pending = 0
	table.mu.Unlock()
	waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, item.receipt.Wait(waitCtx), context.DeadlineExceeded)
	cancel()

	b := batch{id: "retry", items: []queued{{receipt: newReceipt()}}}
	table.requeue([]batch{b}, errors.New("retry"))
	table.mu.Lock()
	assert.Len(t, table.retry, 1)
	table.mu.Unlock()
	table.pending = 1
	table.complete(b)
	assert.NoError(t, b.items[0].receipt.Wait(context.Background()))
	table.mu.Lock()
	table.retry = nil
	table.mu.Unlock()

	table.uploadStart()
	done := make(chan struct{})
	go func() {
		<-done
		table.uploadDone()
	}()
	canceled, cancel = context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, table.waitUploads(canceled), context.Canceled)
	close(done)
	require.NoError(t, table.waitUploads(ctx))

	assert.NoError(t, table.loadSchema(ctx))
	assert.NoError(t, store.Sync(ctx))
	assert.NoError(t, store.Close(ctx))
}

func TestStorageFailureBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "failures")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	zeroHashSchema := diskSchemaFor(testSchema())
	zeroHashSchema.Hash = 0
	zeroHash, err := codec.Pack(objectSchema, zeroHashSchema)
	require.NoError(t, err)
	_, err = decodeSchemaObject(zeroHash)
	assert.ErrorIs(t, err, ErrInvalidSchema)

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	assert.Error(t, table.loadSchema(ctx))
	server.DisableErrorSimulation()

	emptyStore, err := New(bucket, "missing-list")
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err = emptyStore.Open(ctx, "items")
	assert.Error(t, err)
	server.DisableErrorSimulation()

	table.uploadStart()
	done := make(chan struct{})
	go func() {
		<-done
		table.uploadDone()
	}()
	deadline, cancel := context.WithTimeout(ctx, time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, table.sync(deadline), context.DeadlineExceeded)
	close(done)
	require.NoError(t, table.waitUploads(ctx))
	assert.NoError(t, store.Close(ctx))
}

func TestStorageDirectBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "direct")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	_, _, err = store.readSchema(&countContext{cancelAt: 1}, "items")
	assert.ErrorIs(t, err, context.Canceled)

	otherSchema := Schema{"other": {Type: TypeText}}
	otherData, err := codec.Pack(objectSchema, diskSchemaFor(otherSchema))
	require.NoError(t, err)
	server.PutObject("direct/tables/items/schema.bin", otherData)
	assert.ErrorIs(t, table.loadSchema(ctx), ErrInvalidSchema)
	zeroHashOther := diskSchemaFor(otherSchema)
	zeroHashOther.Hash = 0
	otherData, err = codec.Pack(objectSchema, zeroHashOther)
	require.NoError(t, err)
	server.PutObject("direct/tables/items/schema.bin", otherData)
	assert.ErrorIs(t, table.loadSchema(ctx), ErrInvalidSchema)

	server.PutObject("empty/tables/items/schemas/nested/file.bin", []byte("ignored"))
	emptyStore, err := New(bucket, "empty")
	require.NoError(t, err)
	_, err = emptyStore.Open(ctx, "items")
	assert.ErrorIs(t, err, ErrNotFound)

	table.mu.Lock()
	table.retry = []batch{{id: "retry", items: []queued{{receipt: newReceipt()}}}}
	table.mu.Unlock()
	assert.ErrorIs(t, table.sync(&countContext{cancelAt: 3}), context.Canceled)
	table.mu.Lock()
	table.retry = nil
	table.mu.Unlock()

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err = store.Create(ctx, "other", testSchema())
	assert.Error(t, err)
	server.DisableErrorSimulation()
	assert.NoError(t, store.Close(ctx))
}

func TestStorageTransportFailures(t *testing.T) {
	server, bucket := testBucket(t)
	originalClient := s3.DefaultClient
	defer func() { s3.DefaultClient = originalClient }()
	baseTransport := originalClient.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	ctx := context.Background()
	store, err := New(bucket, "transport")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New(bucket, "transport")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	_, receipt := writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait(context.Background()))

	setTransport := func(transport http.RoundTripper) {
		bucket.Client = &http.Client{Transport: transport}
		s3.DefaultClient.Transport = transport
	}
	clearTransport := func() {
		bucket.Client = nil
		s3.DefaultClient = originalClient
	}
	setTransport(failTransport{base: baseTransport, path: "/segments/", query: -1})
	err = reader.Refresh(ctx)
	assert.Error(t, err)
	setTransport(failTransport{base: baseTransport, path: "/segments/", query: 1})
	assert.Error(t, reader.Refresh(ctx))
	clearTransport()

	_, receipt = writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait(context.Background()))
	cancelAfterRead := &countContext{cancelAt: 5}
	assert.ErrorIs(t, reader.Refresh(cancelAfterRead), context.Canceled)

	setTransport(failTransport{base: baseTransport, path: "/schema.bin", query: -1})
	assert.Error(t, table.loadSchema(ctx))
	setTransport(failTransport{base: baseTransport, path: "/schema.bin", query: -1})
	assert.Error(t, table.loadSchema(ctx))
	clearTransport()

	writeStore, err := New(bucket, "write-fail")
	require.NoError(t, err)
	setTransport(failTransport{base: baseTransport, method: http.MethodPut, path: "write-fail/"})
	_, err = writeStore.Create(ctx, "items", testSchema())
	assert.Error(t, err)
	clearTransport()

	server.PutObject("read-fail/tables/items/schema.bin", mustPackSchema(t, testSchema()))
	readStore, err := New(bucket, "read-fail")
	require.NoError(t, err)
	setTransport(failTransport{base: baseTransport, path: "/schema.bin", query: -1})
	_, err = readStore.Open(ctx, "items")
	assert.Error(t, err)
	clearTransport()

	server.PutObject("bad-list/tables/items/schema.bin", []byte("bad"))
	badList, err := New(bucket, "bad-list")
	require.NoError(t, err)
	_, err = badList.Open(ctx, "items")
	assert.Error(t, err)

	versionedSchema := diskSchemaFor(testSchema())
	versionedSchema.Version++
	versioned, err := codec.Pack(objectSchema, versionedSchema)
	require.NoError(t, err)
	_, err = decodeSchemaObject(versioned)
	assert.Error(t, err)
	_, err = decodeSchemaObject([]byte("bad"))
	assert.Error(t, err)

	assert.NoError(t, readerStore.Close(ctx))
	assert.NoError(t, readStore.Close(ctx))
	assert.NoError(t, writeStore.Close(ctx))
	assert.NoError(t, badList.Close(ctx))
	assert.NoError(t, store.Close(ctx))
}

func mustPackSchema(t *testing.T, schema Schema) []byte {
	t.Helper()
	data, err := codec.Pack(objectSchema, diskSchemaFor(schema))
	require.NoError(t, err)
	return data
}

type failTransport struct {
	base   http.RoundTripper
	method string
	path   string
	query  int
}

func (t failTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	target, _ := url.QueryUnescape(req.URL.Path + "?" + req.URL.RawQuery)
	if (t.method == "" || req.Method == t.method) && strings.Contains(target, t.path) {
		matchesQuery := t.query == 0 || (t.query > 0 && req.URL.RawQuery != "") || (t.query < 0 && req.URL.RawQuery == "")
		if matchesQuery {
			return nil, errors.New("transport failure")
		}
	}
	return t.base.RoundTrip(req)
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

func TestStorageSchemaPath(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	data, err := codec.Pack(objectSchema, diskSchemaFor(schema))
	require.NoError(t, err)
	server.PutObject("listing/tables/items/schemas/schema.bin", data)
	server.PutObject("listing/tables/items/schemas/nested/file.bin", data)
	store, err := New(bucket, "listing")
	require.NoError(t, err)
	_, err = store.Open(ctx, "items")
	assert.ErrorIs(t, err, ErrNotFound)
	server.PutObject("listing/tables/items/schema.bin", data)
	table, err := store.Open(ctx, "items")
	require.NoError(t, err)
	assert.Equal(t, schema, table.Schema())

	entries, err := fs.ReadDir(bucket, path.Join("listing", "tables", "items", "schemas"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries)
	assert.NoError(t, store.Close(ctx))
}

func TestStorageTimeout(t *testing.T) {
	_, bucket := testBucket(t)
	store, err := New(bucket, "timeout")
	require.NoError(t, err)
	_, err = store.Create(context.Background(), "items", testSchema())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	assert.Error(t, store.Sync(ctx))
	assert.NoError(t, store.Close(context.Background()))
}
