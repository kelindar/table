package table

import (
	"context"
	"fmt"
	"io/fs"
	"strconv"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

func TestBatchSizeFlush(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/batch-size", WithBucket(bucket), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	_, first := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, first.err)
	table.mu.Lock()
	firstBytes := table.queue[0].size
	table.store.options.MaxBatchBytes = 2*firstBytes + 128
	table.mu.Unlock()
	_, second := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, second.err)
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	err := wait.For(waitCtx, second.done)
	cancel()
	if err != nil {
		require.NoError(t, store.Close(ctx))
		t.Fatalf("size threshold did not flush the batch: %v", err)
	}
	require.NoError(t, first.Wait())
	assert.NotEmpty(t, server.ListObjects("batch-size/tables/items/segments/"))
	require.NoError(t, store.Close(ctx))
}

func TestStorageQueue(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/queue", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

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
