package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlushError(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/tests", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	row, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Flush(waitCtx), context.DeadlineExceeded)
	cancel()
	id := row.ID()
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	other, err := New("s3://table-test/tests", WithBucket(bucket))
	require.NoError(t, err)
	reloaded, err := other.Open(ctx, "items", nil)
	require.NoError(t, err)
	record, err := reloaded.Read(ctx, id)
	require.NoError(t, err)
	_, ok := record.Get[string]("name")
	assert.False(t, ok)
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCloseRetry(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/close-retry", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(waitCtx), context.DeadlineExceeded)
	cancel()
	row, rejected := table.Insert(ctx, func(*Row) error { return nil })
	assert.Empty(t, row.ID())
	assert.ErrorIs(t, rejected.Wait(), ErrClosed)
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	assert.NoError(t, store.Close(ctx))
}

func TestCloseAdmission(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/close", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	const n = 256
	start := make(chan struct{})
	var wg sync.WaitGroup
	receipts := make([]Receipt, n)
	for i := range receipts {
		wg.Go(func() {
			<-start
			_, receipts[i] = table.Write(ctx, "", func(*Row) error { return nil })
		})
	}
	close(start)
	err = store.Close(ctx)
	wg.Wait()
	require.NoError(t, err)
	accepted := 0
	for _, receipt := range receipts {
		if errors.Is(receipt.err, ErrClosed) {
			continue
		}
		require.NoError(t, receipt.Wait())
		accepted++
	}

	other, err := New("s3://table-test/close", WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	reloaded, err := other.Open(ctx, "items", nil)
	require.NoError(t, err)
	seen := 0
	for _, err := range reloaded.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, accepted, seen)
}

func TestRetryDrain(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/retry-drain", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)

	const tableCount = maxUploads * 2
	tables := make([]*Table, tableCount)
	receipts := make([]Receipt, tableCount)
	for i := range tables {
		tables[i], err = store.Open(ctx, fmt.Sprintf("items-%d", i), testSchema())
		require.NoError(t, err)
		_, receipts[i] = tables[i].Write(ctx, "", func(row *Row) error {
			return row.Set("score", i)
		})
		require.NoError(t, receipts[i].err)
	}

	var flush sync.WaitGroup
	for _, table := range tables {
		flush.Go(func() { assert.NoError(t, table.call(ctx, table.flushQueued)) })
	}
	flush.Wait()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for _, receipt := range receipts {
		require.NoError(t, wait.For(waitCtx, receipt.done))
	}
	require.NoError(t, store.Close(ctx))
}

func TestConcurrentLifecycle(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New("s3://table-test/concurrent-shutdown", WithBucket(bucket), WithWAL(t.TempDir()))
	require.NoError(t, err)
	writer, err := writerStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"score": 0})
	require.NoError(t, receipt.Wait())
	readerStore, err := New("s3://table-test/concurrent-shutdown", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)

	// All writers must admit one increment before shutdown can race the rest.
	const writers, updates = 4, 20
	start := make(chan struct{})
	resume := make(chan struct{})
	ready := make(chan error, writers)
	var pending [writers][]Receipt
	var group sync.WaitGroup
	for w := range writers {
		group.Go(func() {
			<-start
			for i := range updates {
				_, next := writer.Write(ctx, row.ID(), func(r *Row) error {
					value, ok := r.Get[int]("score")
					if !ok {
						return ErrInvalidValue
					}
					return r.Set("score", value+1)
				})
				if i == 0 {
					ready <- next.err
					select {
					case <-resume:
					case <-t.Context().Done():
						return
					}
				}
				if errors.Is(next.err, ErrClosed) {
					return
				}
				pending[w] = append(pending[w], next)
			}
		})
	}
	close(start)
	for range writers {
		select {
		case err := <-ready:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("writers did not reach the synchronization barrier")
		}
	}

	// Keep refresh and flush running while the writers race Close.
	stop := make(chan struct{})
	var background sync.WaitGroup
	background.Go(func() {
		err := reader.Refresh(ctx)
		ready <- err
		for err == nil {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				err = reader.Refresh(ctx)
			}
		}
		assert.NoError(t, err)
	})
	background.Go(func() {
		err := writerStore.Flush(ctx)
		ready <- err
		for err == nil {
			select {
			case <-stop:
				return
			default:
				err = writerStore.Flush(ctx)
			}
		}
		assert.ErrorIs(t, err, ErrClosed)
	})
	for range 2 {
		assert.NoError(t, <-ready)
	}
	close(resume)
	err = writerStore.Close(ctx)
	group.Wait()
	close(stop)
	background.Wait()
	require.NoError(t, err)
	require.NoError(t, receipt.Wait())
	successful := 0
	for _, receipts := range pending {
		for _, r := range receipts {
			require.NoError(t, r.Wait())
		}
		successful += len(receipts)
	}
	require.NoError(t, reader.Refresh(ctx))
	local, err := writer.Read(ctx, row.ID())
	require.NoError(t, err)
	localScore, ok := local.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, successful, localScore)
	remote, err := reader.Read(ctx, row.ID())
	require.NoError(t, err)
	remoteScore, ok := remote.Get[int]("score")
	require.True(t, ok)
	assert.Equal(t, localScore, remoteScore)
	require.NoError(t, readerStore.Close(ctx))
}

func TestPendingLimit(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/limit", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	for i := 0; i < maxPending; i++ {
		_, receipt := table.Write(ctx, "", func(*Row) error { return nil })
		require.NoError(t, receipt.err)
	}
	_, rejected := table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), ErrBackpressure)
	server.DisableErrorSimulation()
	require.NoError(t, store.Flush(ctx))
}

func TestStorageSchemaObjects(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	valid, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	server.PutObject("legacy/tables/items/schema.bin", valid)
	store, err := New("s3://table-test/legacy", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, "items", table.ID())

	bad, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	bad[10]++
	server.PutObject("bad/tables/items/schema.bin", bad)
	badStore, err := New("s3://table-test/bad", WithBucket(bucket))
	require.NoError(t, err)
	_, err = badStore.Open(ctx, "items", schema)
	assert.Error(t, err)
	data, err := badStore.storage.Read(ctx, badStore.key("items", "schema.bin"))
	require.NoError(t, err)
	assert.Equal(t, bad, data)

	assert.NoError(t, store.Close(ctx))
}

func TestOpenAtomic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
	}{
		{name: "matching", schema: testSchema()},
		{name: "conflicting", schema: Schema{"other": "TEXT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			barrier := &createBarrier{arrived: make(chan struct{}), release: make(chan struct{})}
			_, bucket := testFaultBucket(t, barrier.handle)
			stores := make([]*Store, 2)
			for i := range stores {
				var err error
				stores[i], err = New("s3://table-test/atomic", WithBucket(bucket))
				require.NoError(t, err)
			}

			type result struct {
				table *Table
				err   error
			}
			results := make(chan result, 2)
			for i, store := range stores {
				schema := testSchema()
				if i == 1 {
					schema = tc.schema
				}
				go func(store *Store, schema Schema) {
					table, err := store.Open(context.Background(), "items", schema)
					results <- result{table: table, err: err}
				}(store, schema)
			}

			for range 2 {
				select {
				case <-barrier.arrived:
				case <-time.After(5 * time.Second):
					t.Fatal("both creators did not reach conditional write")
				}
			}
			close(barrier.release)

			var opened, mismatched int
			for range 2 {
				got := <-results
				switch {
				case got.err == nil:
					opened++
					assert.NotNil(t, got.table)
				case errors.Is(got.err, ErrInvalidSchema):
					mismatched++
					assert.Nil(t, got.table)
				default:
					t.Errorf("Open returned %v", got.err)
				}
			}
			wantOpened, wantMismatched := 2, 0
			if tc.name == "conflicting" {
				wantOpened, wantMismatched = 1, 1
			}
			assert.Equal(t, wantOpened, opened)
			assert.Equal(t, wantMismatched, mismatched)
			stored, _, err := stores[0].readSchema(context.Background(), "items")
			require.NoError(t, err)
			for _, store := range stores {
				for _, table := range store.tables {
					assert.Equal(t, stored, table.Schema())
					assert.Equal(t, schemaHash(stored), table.hash)
				}
				assert.NoError(t, store.Close(context.Background()))
			}
		})
	}
}

func TestAcceptedRetry(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/accepted-retry", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	flushNow := func() (int, error) {
		var pending int
		err := table.call(ctx, func() error {
			err := table.flushQueued()
			table.stopFlush()
			pending = table.pending
			return err
		})
		return pending, err
	}

	store.newSegmentID = func() (string, error) {
		return "", errors.New("temporary ID failure")
	}
	first, receipt := writeValues(t, table, ctx, "", nil)
	pending, err := flushNow()
	require.Error(t, err)
	assert.Equal(t, 1, pending)

	var id uint32
	store.newSegmentID = func() (string, error) {
		id++
		return fmt.Sprintf("retry-%d", id), nil
	}
	second, _ := writeValues(t, table, ctx, "", nil)
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	store.encodeSegment = func(segmentOf[queued]) ([]byte, error) {
		return nil, errors.New("temporary encoding failure")
	}
	third, receipt := writeValues(t, table, ctx, "", nil)
	pending, err = flushNow()
	require.Error(t, err)
	assert.Equal(t, 1, pending)
	store.encodeSegment = nil
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	readerStore, err := New("s3://table-test/accepted-retry", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	for _, row := range []Row{first, second, third} {
		_, err := reader.Read(ctx, row.ID())
		require.NoError(t, err, "accepted row %q was lost", row.ID())
	}
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestReceiptDurable(t *testing.T) {
	lostResponse := &lostResponse{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		lost:    make(chan struct{}),
	}
	server, bucket := testFaultBucket(t, lostResponse.handle)
	ctx := context.Background()
	store, err := New("s3://table-test/response-loss", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", nil)
	select {
	case <-lostResponse.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not start")
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	select {
	case <-receipt.done:
		t.Fatal("receipt completed before upload")
	default:
	}
	cancel()
	close(lostResponse.release)
	select {
	case <-lostResponse.lost:
	case <-time.After(5 * time.Second):
		t.Fatal("mock S3 response was not lost")
	}
	assert.Len(t, server.ListObjects("response-loss/tables/items/segments/"), 1)

	waitCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
	require.NoError(t, wait.For(waitCtx, receipt.done))
	segmentWrites := 0
	for _, request := range server.GetRequestLog() {
		if request.Method == http.MethodPut && strings.Contains(request.Path, "/segments/") {
			segmentWrites++
		}
	}
	assert.Equal(t, 2, segmentWrites)
	require.NoError(t, store.Flush(waitCtx))
	cancel()
	readerStore, err := New("s3://table-test/response-loss", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	_, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestQueueDeadline(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/queue-deadline", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	objects := &stalledObjects{
		objectStore: store.storage,
		entered:     make(chan struct{}, maxUploads),
		release:     make(chan struct{}),
	}
	store.storage = objects
	flushNow := func() error {
		return table.call(ctx, func() error {
			err := table.flushQueued()
			table.stopFlush()
			return err
		})
	}
	receipts := make([]Receipt, 0, maxUploads+uploadBacklog+1)
	flushDone := make(chan error, 1)
	for i := 0; i < maxUploads+uploadBacklog+1; i++ {
		_, receipt := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", fmt.Sprintf("row-%d", i))
		})
		require.NoError(t, receipt.err)
		receipts = append(receipts, receipt)
		if i == maxUploads+uploadBacklog {
			go func() {
				flushDone <- flushNow()
			}()
		} else {
			require.NoError(t, flushNow())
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
	case err := <-flushDone:
		require.NoError(t, err)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("full upload queue blocked coordinator flush")
	}

	deadline, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, store.Flush(deadline), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(deadline), context.DeadlineExceeded)
	cancel()
	close(objects.release)
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait())
	}
	var pending int
	require.NoError(t, table.call(ctx, func() error {
		pending = table.pending
		return nil
	}))
	assert.Zero(t, pending)
	require.NoError(t, store.Close(ctx))
}

func TestStorageContext(t *testing.T) {
	ctx := t.Context()
	// The handler cancels the request only after it reaches the server.
	// A timeout before arrival must not count as in-flight cancellation.
	arrivals := make(chan context.CancelFunc, 1)
	_, bucket := testFaultBucket(t, func(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
		select {
		case cancel := <-arrivals:
			cancel()
			<-req.Context().Done()
			return true
		default:
			return false
		}
	})
	store, err := New("s3://table-test/storage-context", WithBucket(bucket), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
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

func TestSegmentAtomic(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/segment-atomic", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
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
	_, err = table.Read(ctx, "valid-row")
	require.NoError(t, err)
	assert.Contains(t, table.known, "atomic.bin")
	require.NoError(t, store.Close(ctx))
}

func TestSegmentFields(t *testing.T) {
	table := &Table{store: &Store{options: options{MaxValueBytes: 5}}, hash: 1, fields: mustFields(Schema{
		"name":  "TEXT",
		"score": "REAL",
	})}
	marker := stamp{Physical: 1, Actor: "actor"}
	valid := mutation{
		ID: "row", Stamp: marker, Field: "name",
		Value: cell{Type: column.Text, Text: validName},
	}
	segmentFor := func(m mutation) segment {
		return segment{ID: "segment", SchemaHash: table.hash, Mutations: []mutation{m}}
	}
	require.NoError(t, table.validateSegment(segmentFor(valid)))

	cases := map[string]func(*mutation){
		"row ID":        func(m *mutation) { m.ID = "bad/id" },
		"field ID":      func(m *mutation) { m.Field = "missing" },
		"value type":    func(m *mutation) { m.Value.Type = column.Real },
		"value payload": func(m *mutation) { m.Value.Number = 3 },
		"value length":  func(m *mutation) { m.Value.Text = "longer" },
		"zero clock":    func(m *mutation) { m.Stamp.Physical = 0 },
		"missing actor": func(m *mutation) { m.Stamp.Actor = "" },
		"non-finite":    func(m *mutation) { m.Field = scoreField; m.Value = cell{Type: column.Real, Number: math.NaN()} },
		"two forms": func(m *mutation) {
			m.Values = map[string]cell{scoreField: {Type: column.Real, Number: 1}}
		},
		"no operation": func(m *mutation) { m.Existence = existenceUnchanged; m.Field = ""; m.Value = cell{} },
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
	opts := []Option{
		WithBucket(bucket), WithFlushInterval(time.Hour), WithMaxBatchBytes(200),
		WithPending(16, 8192), WithStorePending(20, 16384),
		WithMaxValueBytes(4), WithMaxObjectBytes(512),
	}
	store, err := New("s3://table-test/resource-limits", opts...)
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", Schema{"name": "TEXT"})
	require.NoError(t, err)
	_, rejected := table.Write(ctx, "", func(row *Row) error { return row.Set("name", "12345") })
	assert.ErrorIs(t, rejected.Wait(), ErrTooLarge)
	assert.Empty(t, table.records)

	var receipts []Receipt
	for i := range 8 {
		_, receipt := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", fmt.Sprintf("r%d", i))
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
	_, err = store.storage.Read(ctx, "resource-limits/tables/items/segments/oversized.bin")
	assert.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, store.Close(ctx))
}

func TestBatchSizeFlush(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/batch-size", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, first := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, first.err)
	table.mu.Lock()
	firstBytes := table.queue[0].size
	table.store.options.MaxBatchBytes = 2*firstBytes + 128
	table.mu.Unlock()
	_, second := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, second.err)
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	err = wait.For(waitCtx, second.done)
	cancel()
	if err != nil {
		require.NoError(t, store.Close(ctx))
		t.Fatalf("size threshold did not flush the batch: %v", err)
	}
	require.NoError(t, first.Wait())
	assert.NotEmpty(t, server.ListObjects("batch-size/tables/items/segments/"))
	require.NoError(t, store.Close(ctx))
}

func BenchmarkBatchIntervals(b *testing.B) {
	for _, interval := range []time.Duration{time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond} {
		b.Run(interval.String(), func(b *testing.B) {
			server, bucket := testBucket(b)
			store, err := New("s3://table-test/batch-interval", WithBucket(bucket), WithFlushInterval(interval))
			if err != nil {
				b.Fatal(err)
			}
			table, err := store.Open(context.Background(), "items", testSchema())
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, receipt := table.Write(ctx, "", func(row *Row) error { return row.Set("score", i) })
				if receipt.err != nil {
					b.Fatal(receipt.err)
				}
				if (i+1)%128 == 0 {
					if err := store.Flush(ctx); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			if err := store.Flush(ctx); err != nil {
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
	opts := []Option{WithBucket(bucket), WithFlushInterval(time.Hour), WithPending(2, 0), WithStorePending(3, 0)}
	store, err := New("s3://table-test/pending-limits", opts...)
	require.NoError(t, err)
	first, err := store.Open(ctx, "first", testSchema())
	require.NoError(t, err)
	second, err := store.Open(ctx, "second", testSchema())
	require.NoError(t, err)
	for range 2 {
		_, receipt := first.Write(ctx, "", func(*Row) error { return nil })
		require.NoError(t, receipt.err)
	}
	_, rejected := first.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), ErrBackpressure)
	_, receipt := second.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	_, rejected = second.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), ErrBackpressure)
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestPendingBytes(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/pending-bytes", WithBucket(bucket), WithPending(0, 1), WithStorePending(0, 1))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, rejected := table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), ErrBackpressure)
	assert.Empty(t, table.records)
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	require.NoError(t, store.Close(ctx))
}

func TestWriteNoop(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/noop", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "same"})
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	baseline := len(server.ListObjects("noop/tables/items/segments/"))

	unchanged, receipt := table.Write(ctx, row.ID(), func(*Row) error { return nil })
	require.NoError(t, receipt.Wait())
	assert.Nil(t, receipt.done)
	assert.Equal(t, row.ID(), unchanged.ID())
	value, ok := unchanged.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "same", value)
	require.NoError(t, store.Flush(ctx))
	assert.Equal(t, baseline, len(server.ListObjects("noop/tables/items/segments/")))

	var retained *Row
	unchanged, receipt = table.Write(ctx, row.ID(), func(row *Row) error {
		retained = row
		return row.UnmarshalJSON([]byte(`{"name":"same"}`))
	})
	require.NoError(t, receipt.Wait())
	assert.Nil(t, receipt.done)
	require.NoError(t, retained.Set("name", "outside"))
	value, ok = unchanged.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "same", value)

	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set("name", "same") })
	require.NoError(t, receipt.err)
	require.NotNil(t, receipt.done)
	require.NoError(t, store.Flush(ctx))
	assert.Equal(t, baseline+1, len(server.ListObjects("noop/tables/items/segments/")))

	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error {
		if err := row.Set("name", "same"); err != nil {
			return err
		}
		return row.UnmarshalJSON([]byte(`{"name":"same"}`))
	})
	require.NoError(t, receipt.err)
	require.NotNil(t, receipt.done)
	require.NoError(t, store.Flush(ctx))
	assert.Equal(t, baseline+2, len(server.ListObjects("noop/tables/items/segments/")))

	_, receipt = table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NotNil(t, receipt.done)
	require.NoError(t, store.Flush(ctx))
	assert.Equal(t, baseline+3, len(server.ListObjects("noop/tables/items/segments/")))
	require.NoError(t, store.Close(ctx))
}

var errInjectedRefresh = errors.New("injected refresh failure")

type countRefreshList struct {
	objectStore
	mu           sync.Mutex
	segmentLists int
	fail         bool
}

func (s *countRefreshList) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if strings.HasSuffix(key, "/segments") {
		s.mu.Lock()
		s.segmentLists++
		fail := s.fail
		s.mu.Unlock()
		if fail {
			return nil, errInjectedRefresh
		}
	}
	return s.objectStore.List(ctx, key)
}

func (s *countRefreshList) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segmentLists
}

func TestFlushRefresh(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	open := func() (*Store, *Table) {
		store, err := New("s3://table-test/directions", WithBucket(bucket),
			WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items, err := store.Open(ctx, "items", testSchema())
		require.NoError(t, err)
		return store, items
	}
	writerStore, writer := open()
	readerStore, reader := open()
	row, receipt := writeValues(t, writer, ctx, "", nil)

	require.NoError(t, writer.Refresh(ctx))
	require.Equal(t, 1, writer.Stats().PendingWrites)
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, receipt.Wait())

	require.NoError(t, readerStore.Flush(ctx))
	_, err := reader.Read(ctx, row.ID())
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, reader.Refresh(ctx))
	_, err = reader.Read(ctx, row.ID())
	require.NoError(t, err)
}

func TestPeriodicRefreshStats(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore, err := New("s3://table-test/periodic-refresh", WithBucket(bucket))
	require.NoError(t, err)
	writer, err := writerStore.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New("s3://table-test/periodic-refresh", WithBucket(bucket), WithRefreshInterval(15*time.Millisecond))
	require.NoError(t, err)
	counting := &countRefreshList{objectStore: readerStore.storage}
	readerStore.storage = counting
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"name": "remote"})
	require.NoError(t, receipt.Wait())

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		_, err := reader.Read(ctx, row.ID())
		assert.NoError(check, err)
	}, 3*time.Second, 5*time.Millisecond)
	stats := reader.Stats()
	assert.False(t, stats.LastRefresh.IsZero())
	assert.NoError(t, stats.RefreshError)
	assert.Positive(t, counting.count())

	counting.mu.Lock()
	counting.fail = true
	counting.mu.Unlock()
	assert.ErrorIs(t, reader.Refresh(ctx), errInjectedRefresh)
	failed := reader.Stats()
	assert.False(t, failed.LastRefresh.Before(stats.LastRefresh))
	assert.ErrorIs(t, failed.RefreshError, errInjectedRefresh)
	counting.mu.Lock()
	counting.fail = false
	counting.mu.Unlock()
	require.NoError(t, reader.Refresh(ctx))
	stats = reader.Stats()
	assert.NoError(t, stats.RefreshError)

	require.NoError(t, readerStore.Close(ctx))
	listCount := counting.count()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, listCount, counting.count())
	require.NoError(t, writerStore.Close(ctx))
}

func testFaultBucket(t testing.TB, hook func(*mock.Server, http.ResponseWriter, *http.Request) bool) (*mock.Server, *s3.Bucket) {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if hook != nil && hook(server, w, req) {
			return
		}
		server.ServeHTTP(w, req)
	}))
	t.Cleanup(endpoint.Close)
	key := aws.DeriveKey(endpoint.URL, "access", "secret", "us-east-1", "s3")
	return server, s3.NewBucket(key, "table-test")
}

func closeRequest(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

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

type lostResponse struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
	lost    chan struct{}
}

func (r *lostResponse) handle(server *mock.Server, w http.ResponseWriter, req *http.Request) bool {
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
				return true
			}
			server.ServeHTTP(httptest.NewRecorder(), req)
			closeRequest(w)
			close(r.lost)
			return true
		}
	}
	return false
}

type createBarrier struct {
	mu      sync.Mutex
	count   int
	arrived chan struct{}
	release chan struct{}
}

func (b *createBarrier) handle(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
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
				return true
			}
		}
	}
	return false
}

func TestStorageRefreshErrors(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/refresh-errors", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.NoError(t, table.Refresh(ctx))

	server.PutObject("refresh-errors/tables/items/segments/ignore.txt", []byte("ignore"))
	server.PutObject("refresh-errors/tables/items/segments/nested/file.bin", []byte("ignore"))
	assert.NoError(t, table.Refresh(ctx))

	wrong := segment{ID: "wrong", SchemaHash: table.hash}
	data, err := codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	data[4]++
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{ID: "wrong", SchemaHash: table.hash + 1}
	data, err = codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{ID: "other", SchemaHash: table.hash}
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
	store, err := New("s3://table-test/queue", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, store.Flush(canceled), context.Canceled)

	require.NoError(t, store.reservePending(1, 0))
	receipt := newReceipt()
	b := &batch{key: table.key("segments/finished.bin"), items: []queued{{done: receipt.done}}}
	var pending int
	require.NoError(t, table.call(ctx, func() error {
		table.pending = 1
		table.batches = append(table.batches, b)
		table.finish(b, nil)
		pending = table.pending
		return nil
	}))
	assert.Zero(t, pending)
	assert.NoError(t, receipt.Wait())

	assert.NoError(t, table.loadSchema(ctx))
	assert.NoError(t, store.Flush(ctx))
	assert.NoError(t, store.Close(ctx))
}

func TestStorageFailureBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/failures", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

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

	emptyStore, err := New("s3://table-test/missing-list", WithBucket(bucket))
	require.NoError(t, err)
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err = emptyStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	server.DisableErrorSimulation()

	assert.NoError(t, store.Close(ctx))
}

func TestStorageDirectBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/direct", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	_, _, err = store.readSchema(&countContext{cancelAt: 1}, "items")
	assert.ErrorIs(t, err, context.Canceled)

	otherSchema := Schema{"other": "TEXT"}
	otherData, err := codec.Pack(objectSchema, otherSchema)
	require.NoError(t, err)
	server.PutObject("direct/tables/items/schema.bin", otherData)
	assert.ErrorIs(t, table.loadSchema(ctx), ErrInvalidSchema)

	server.PutObject("empty/tables/items/schemas/nested/file.bin", []byte("ignored"))
	emptyStore, err := New("s3://table-test/empty", WithBucket(bucket))
	require.NoError(t, err)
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
	server, bucket := testFaultBucket(t, func(_ *mock.Server, w http.ResponseWriter, req *http.Request) bool {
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
	store, err := New("s3://table-test/transport", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	readerStore, err := New("s3://table-test/transport", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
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
	err = reader.Refresh(ctx)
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

	writeStore, err := New("s3://table-test/write-fail", WithBucket(bucket))
	require.NoError(t, err)
	setFailure(http.MethodPut, "write-fail/", 0)
	_, err = writeStore.Open(ctx, "items", testSchema())
	assert.Error(t, err)
	clearFailure()

	server.PutObject("read-fail/tables/items/schema.bin", mustPackSchema(t, testSchema()))
	readStore, err := New("s3://table-test/read-fail", WithBucket(bucket))
	require.NoError(t, err)
	setFailure("", "/schema.bin", -1)
	_, err = readStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	clearFailure()

	server.PutObject("bad-list/tables/items/schema.bin", []byte("bad"))
	badList, err := New("s3://table-test/bad-list", WithBucket(bucket))
	require.NoError(t, err)
	_, err = badList.Open(ctx, "items", nil)
	assert.Error(t, err)

	versioned, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	versioned[4]++
	_, _, err = decodeSchemaObject(versioned)
	assert.Error(t, err)
	_, _, err = decodeSchemaObject([]byte("bad"))
	assert.Error(t, err)

	assert.NoError(t, readerStore.Close(ctx))
	assert.NoError(t, readStore.Close(ctx))
	assert.NoError(t, writeStore.Close(ctx))
	assert.NoError(t, badList.Close(ctx))
	assert.NoError(t, store.Close(ctx))
}

func mustPackSchema(t *testing.T, schema Schema) []byte {
	t.Helper()
	data, err := codec.Pack(objectSchema, schema)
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

func TestStorageSchemaPath(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	data, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	server.PutObject("listing/tables/items/schemas/schema.bin", data)
	server.PutObject("listing/tables/items/schemas/nested/file.bin", data)
	store, err := New("s3://table-test/listing", WithBucket(bucket))
	require.NoError(t, err)
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	server.PutObject("listing/tables/items/schema.bin", data)
	table, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, schema, table.Schema())

	entries, err := fs.ReadDir(bucket, path.Join("listing", "tables", "items", "schemas"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries)
	assert.NoError(t, store.Close(ctx))
}

func TestStorageTimeout(t *testing.T) {
	_, bucket := testBucket(t)
	store, err := New("s3://table-test/timeout", WithBucket(bucket))
	require.NoError(t, err)
	_, err = store.Open(context.Background(), "items", testSchema())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	assert.ErrorIs(t, store.Flush(ctx), context.DeadlineExceeded)
	assert.NoError(t, store.Close(context.Background()))
}

// BenchmarkReplication uses the mock bucket unless TABLE_BENCH_S3 is set.
// Live runs leave objects under a fresh prefix. Use -benchtime=1x.
func BenchmarkReplication(b *testing.B) {
	size := func(name string, fallback int) int {
		value := os.Getenv(name)
		if value == "" {
			return fallback
		}
		n, err := strconv.Atoi(value)
		require.NoError(b, err, name)
		require.Positive(b, n, name)
		return n
	}
	rows := size("TABLE_BENCH_ROWS", 1024)
	writers := size("TABLE_BENCH_WRITERS", 2)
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
	var calls objectCalls
	type totals struct {
		elapsed                 time.Duration
		requests, read, written int64
	}
	phases := make(map[string]*totals)
	measure := func(name string, run func()) {
		calls.requests.Store(0)
		calls.read.Store(0)
		calls.written.Store(0)
		start := time.Now()
		run()
		elapsed := time.Since(start)
		if phases[name] == nil {
			phases[name] = new(totals)
		}
		t := phases[name]
		t.elapsed += elapsed
		t.requests += calls.requests.Load()
		t.read += calls.read.Load()
		t.written += calls.written.Load()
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
			store.storage = countedStore{store.storage, &calls}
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
			require.NoError(b, tables[0].writeCheckpoint(ctx))
			require.NoError(b, tables[0].prune(ctx))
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
			require.NoError(b, tables[0].writeCheckpoint(ctx))
			require.NoError(b, tables[0].prune(ctx))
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

// Count logical operations and object payloads, excluding headers, list
// responses and retries internal to the S3 client.
type objectCalls struct {
	requests, read, written atomic.Int64
}

type countedStore struct {
	objectStore
	*objectCalls
}

func (s countedStore) Read(ctx context.Context, key string) ([]byte, error) {
	s.requests.Add(1)
	data, err := s.objectStore.Read(ctx, key)
	s.read.Add(int64(len(data)))
	return data, err
}

func (s countedStore) ReadVersion(ctx context.Context, key string) ([]byte, string, error) {
	s.requests.Add(1)
	data, version, err := s.objectStore.ReadVersion(ctx, key)
	s.read.Add(int64(len(data)))
	return data, version, err
}

func (s countedStore) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	s.requests.Add(1)
	return s.objectStore.List(ctx, key)
}

func (s countedStore) Write(ctx context.Context, key string, data []byte) error {
	s.requests.Add(1)
	s.written.Add(int64(len(data)))
	return s.objectStore.Write(ctx, key, data)
}

func (s countedStore) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	s.requests.Add(1)
	s.written.Add(int64(len(data)))
	return s.objectStore.Create(ctx, key, data)
}

func (s countedStore) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	s.requests.Add(1)
	s.written.Add(int64(len(data)))
	return s.objectStore.Replace(ctx, key, etag, data)
}

func (s countedStore) Delete(ctx context.Context, key string) error {
	s.requests.Add(1)
	return s.objectStore.Delete(ctx, key)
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
	store, err := New("s3://table-test/close-checkpoint", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	for _, id := range []string{"one", "two"} {
		items, err := store.Open(ctx, id, testSchema())
		require.NoError(t, err)
		_, receipt := writeValues(t, items, ctx, "", nil)
		require.NoError(t, receipt.Wait())
	}
	// Fail the first checkpoint, then cancel the second, in either table order.
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	objects := &failingFinalization{objectStore: store.storage, cancel: cancel}
	store.storage = objects
	err = store.Close(request)
	store.storage = objects.objectStore
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, storeClosing, store.state.Load())
	require.NoError(t, store.Close(ctx))
}

func TestCloseDuringWrite(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store, err := New("s3://table-test/close-write", WithBucket(bucket))
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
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

func TestSplitRetry(t *testing.T) {
	opts, err := (options{}).defaults()
	require.NoError(t, err)
	store := &Store{options: opts}
	previous := &batch{running: true}
	items := &Table{store: store, batches: make([]*batch, 1, 2)}
	items.batches[0] = previous
	for i := range 7 {
		items.enqueue(queued{Mutation: mutation{ID: strconv.Itoa(i)}, size: int64(i + 1)})
	}
	original := items.queue
	// Split twice, then fail after growing the slice of prepared batches.
	fail := true
	store.encodeSegment = func(seg segmentOf[queued]) ([]byte, error) {
		switch {
		case len(seg.Mutations) > 2:
			return nil, ErrTooLarge
		case fail && seg.Mutations[0].Mutation.ID == "2":
			return nil, fs.ErrPermission
		}
		return []byte{1}, nil
	}
	require.ErrorIs(t, items.prepareBatches(), fs.ErrPermission)
	assert.Equal(t, []*batch{previous}, items.batches)
	assert.Nil(t, items.batches[:2][1])
	assert.Equal(t, original, items.queue)
	assert.Equal(t, int64(28), items.queueBytes)

	fail = false
	require.NoError(t, items.prepareBatches())
	assert.Empty(t, items.queue)
	assert.Zero(t, items.queueBytes)
	var recovered []queued
	var size int64
	for i, b := range items.batches[1:] {
		assert.Equal(t, i+1, b.index)
		recovered = append(recovered, b.items...)
		size += b.size
	}
	assert.Equal(t, original, recovered)
	assert.Equal(t, items.pendingBytes, size)
}

func TestRefreshUpload(t *testing.T) {
	for mode, publish := range map[string]bool{"segment only": false, "peer checkpoint": true} {
		t.Run(mode, func(t *testing.T) {
			server, bucket := testBucket(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			store, err := New("s3://table-test/overlap", WithBucket(bucket), WithRefreshInterval(time.Hour))
			require.NoError(t, err)
			defer func() { assert.NoError(t, store.Close(context.Background())) }()
			items, err := store.Open(ctx, "items", testSchema())
			require.NoError(t, err)

			// Pause after the listing is captured, then finish a local upload.
			barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
			store.storage = barrier
			refreshed := make(chan error, 1)
			go func() { refreshed <- items.Refresh(ctx) }()
			select {
			case <-barrier.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, receipt := writeValues(t, items, ctx, "", map[string]any{"name": "new"})
			require.NoError(t, store.Flush(ctx))
			require.NoError(t, receipt.Wait())
			if publish {
				// A peer can publish the new segment in a checkpoint before
				// our refresh reads the head that follows the older listing.
				peer, err := New("s3://table-test/overlap", WithBucket(bucket), WithRefreshInterval(time.Hour))
				require.NoError(t, err)
				defer func() { assert.NoError(t, peer.Close(context.Background())) }()
				other, err := peer.Open(ctx, "items", nil)
				require.NoError(t, err)
				require.NoError(t, other.writeCheckpoint(ctx))
			}
			close(barrier.release)
			require.NoError(t, <-refreshed)

			// The next refresh must not download the writer's own segment.
			start := len(server.GetRequestLog())
			require.NoError(t, items.Refresh(ctx))
			for _, req := range server.GetRequestLog()[start:] {
				if req.Method == "GET" {
					assert.NotContains(t, req.Path, "/segments/")
				}
			}
		})
	}
}
