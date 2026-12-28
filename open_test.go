package table

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const otherField = "other"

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
	store := mustStore(t, "s3://table-test/open", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	_, err := store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Empty(t, store.tables)

	schema := testSchema()
	created := mustOpen(ctx, t, store, "items", schema)
	schema[nameField] = realType
	assert.Equal(t, testSchema(), created.Schema())
	again := mustOpen(ctx, t, store, "items", testSchema())
	assert.Same(t, created, again)
	opened := mustOpen(ctx, t, store, "items", nil)
	assert.Same(t, created, opened)

	reader := mustStore(t, "s3://table-test/open", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	_, err = reader.Open(ctx, "items", Schema{otherField: textType})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = reader.Open(ctx, "items", schema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, reader.tables)
	loaded := mustOpen(ctx, t, reader, "items", testSchema())
	assert.Equal(t, created.Schema(), loaded.Schema())
}

func TestStoreValidation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	_, err := New("invalid")
	assert.Error(t, err)
	store := mustStore(t, "s3://table-test/prefix", WithBucket(bucket))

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
	_, err = store.Open(ctx, "items", Schema{nameField: ""})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, store.tables)
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	created := mustOpen(ctx, t, store, "items", testSchema())
	opened := mustOpen(ctx, t, store, "items", nil)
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
	store := mustStore(t, "s3://table-test/open-branches", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	otherSchema := Schema{otherField: textType}
	server.PutObject(store.key("items", "schema.bin"), mustPackSchema(t, otherSchema))
	_, err := store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrInvalidSchema)

	closing := mustStore(t, "s3://table-test/closing", WithBucket(bucket))
	closing.state.Store(storeClosing)
	_, err = closing.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.NoError(t, closing.Close(ctx))

	assert.NoError(t, store.Close(ctx))
	assert.NotNil(t, table)
}

func TestCloseDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writer := mustStore(t, "s3://table-test/close-during-open", WithBucket(bucket))
	mustOpen(ctx, t, writer, "items", testSchema())
	require.NoError(t, writer.Close(ctx))

	store := mustStore(t, "s3://table-test/close-during-open", WithBucket(bucket), WithRefreshInterval(time.Millisecond))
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

func TestParallelOpen(t *testing.T) {
	const shared = "items"
	barrier := &createBarrier{arrived: make(chan struct{}, 2), release: make(chan struct{})}
	_, bucket := testFaultBucket(t, barrier.handle)
	s := mustStore(t, "s3://table-test/parallel-open", WithBucket(bucket), WithWAL(t.TempDir()))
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
	_, err := s.Open(wait, shared, nil)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	release()
	for range 2 {
		require.NoError(t, <-results)
	}
	again := mustOpen(ctx, t, s, shared, nil)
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

func (r *schemaReads) ReadVersion(ctx context.Context, _ string) ([]byte, string, error) {
	r.calls.Add(1)
	select {
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-r.release:
		return r.data, "", nil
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
		{"different", Schema{otherField: textType}, false, ErrInvalidSchema, 1},
		{"retry", nil, true, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const id = "cached"
				schema := testSchema()
				defs := mustFields(schema)
				table := &Table{schema: schema, fields: defs, hash: schemaHash(schema)}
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

func TestValidateID(t *testing.T) {
	for _, id := range []string{"", ".", "..", "a/b", `a\b`} {
		assert.ErrorIs(t, validateID(id), ErrInvalidID)
	}
	assert.NoError(t, validateID("row-1"))
}
