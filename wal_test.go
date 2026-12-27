package table

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BenchmarkWALCommit measures local durable admission, excluding S3 uploads.
func BenchmarkWALCommit(b *testing.B) {
	for _, writers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("writers%d", writers), func(b *testing.B) {
			_, bucket := testBucket(b)
			ctx := b.Context()
			store, err := New("s3://table-test/commit", WithBucket(bucket), WithWAL(b.TempDir()),
				WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			require.NoError(b, err)
			defer func() { assert.NoError(b, store.Close(ctx)) }()
			items, err := store.Open(ctx, "items", testSchema())
			require.NoError(b, err)
			name := strings.Repeat("x", 256)
			edit := func(row *Row) error { return row.Set("name", name) }
			const count = 512
			for b.Loop() {
				var wg sync.WaitGroup
				for range writers {
					wg.Go(func() {
						for range count / writers {
							if _, r := items.Insert(ctx, edit); r.err != nil {
								b.Error(r.err)
								return
							}
						}
					})
				}
				wg.Wait()
				b.StopTimer()
				require.NoError(b, store.Flush(ctx))
				b.StartTimer()
			}
			b.ReportMetric(float64(b.N*count)/b.Elapsed().Seconds(), "writes/s")
		})
	}
}

// Use a real WAL and a local upload sink. Both tests control the order
// in which writers queue without depending on network or disk timing.
func groupTable(t *testing.T) *Table {
	t.Helper()
	opts, err := (options{WALDir: t.TempDir(), FlushInterval: time.Hour}).defaults()
	require.NoError(t, err)
	log, err := wal.Open(opts.WALDir, "group", "items")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, log.Close()) })
	store := &Store{ctx: t.Context(), actor: "writer", options: opts, storage: discardedUploads{}, uploads: upload.New(1, 1)}
	t.Cleanup(store.uploads.Stop)
	items := &Table{store: store, wal: log, id: "items", fields: mustFields(testSchema()), records: make(map[string]recordState), known: make(map[string]segmentState)}
	store.opened = []*Table{items}
	items.start()
	t.Cleanup(items.stopFlush)
	return items
}

func TestGroupCommit(t *testing.T) {
	const score = "score"
	for _, scenario := range []string{"success", "closed log", "same row"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				items := groupTable(t)
				store := items.store
				var id string
				if scenario == "same row" {
					row, _ := writeValues(t, items, ctx, "", map[string]any{score: 0})
					id = row.ID()
				}

				// Queue all callers before the first edit, without relying on disk speed.
				items.commandMu.Lock()
				var wg sync.WaitGroup
				var calls int
				for range 3 {
					wg.Go(func() {
						row, receipt := items.Write(ctx, id, func(row *Row) error {
							calls++
							if id != "" {
								value, ok := row.Get[int](score)
								assert.True(t, ok)
								return row.Set(score, value+1)
							}
							assert.Empty(t, items.records, "a staged row became visible before sync")
							assert.Empty(t, items.queue, "a staged row entered the upload queue before sync")
							assert.Zero(t, items.pending)
							if scenario == "closed log" && calls == 3 {
								assert.NoError(t, items.wal.Close())
							}
							return row.Set("name", "group")
						})
						if scenario == "closed log" {
							assert.Error(t, receipt.err)
							assert.Empty(t, row.ID())
							assert.Nil(t, receipt.done)
							return
						}
						assert.NoError(t, receipt.err)
						assert.NotEmpty(t, row.ID())
					})
				}
				synctest.Wait()
				assert.Equal(t, int32(3), items.waiting.Load())
				items.commandMu.Unlock()
				wg.Wait()
				require.Equal(t, 3, calls)
				switch scenario {
				case "closed log":
					assert.Empty(t, items.records)
					assert.Empty(t, items.queue)
					assert.Zero(t, items.pending)
					assert.Zero(t, items.pendingBytes)
					assert.Zero(t, store.pending)
					assert.Zero(t, store.pendingBytes)
				case "same row":
					row, err := items.Read(ctx, id)
					require.NoError(t, err)
					value, ok := row.Get[int](score)
					assert.True(t, ok)
					assert.Equal(t, 3, value)
				default:
					assert.Len(t, items.records, 3)
					require.NoError(t, store.Flush(ctx))
					assert.Zero(t, items.wal.Bytes())
				}
			})
		})
	}
}

func TestGroupAbort(t *testing.T) {
	for _, scenario := range []string{"cancel", "cancel on handoff", "panic"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				items := groupTable(t)
				entered := make(chan struct{})
				first := make(chan Receipt, 1)
				go func() {
					_, r := items.Insert(ctx, func(*Row) error {
						close(entered)
						synctest.Wait()
						assert.Equal(t, int32(1), items.waiting.Load())
						return nil
					})
					first <- r
				}()
				<-entered
				switch scenario {
				case "cancel":
					child, stop := context.WithCancel(ctx)
					_, r := items.Insert(child, func(*Row) error { stop(); return nil })
					assert.ErrorIs(t, r.err, context.Canceled)
				case "cancel on handoff":
					// Cancel as the command gate passes to the final waiter.
					_, r := items.Insert(&countContext{cancelAt: 2}, func(*Row) error {
						t.Error("canceled writer entered the callback")
						return nil
					})
					assert.ErrorIs(t, r.err, context.Canceled)
				case "panic":
					assert.PanicsWithValue(t, "abort", func() {
						items.Insert(ctx, func(*Row) error { panic("abort") })
					})
				}
				select {
				case r := <-first:
					require.NoError(t, r.err)
					require.NoError(t, items.store.Flush(ctx))
					assert.NoError(t, r.Wait())
				case <-ctx.Done():
					t.Fatal("earlier writer was stranded")
				}
				assert.Len(t, items.records, 1)
				assert.Zero(t, items.store.pending)
			})
		})
	}
}

func TestRowJSON(t *testing.T) {
	row := Row{schema: mustFields(Schema{
		"name":  "TEXT",
		"score": "REAL",
	})}
	require.NoError(t, json.Unmarshal([]byte(`{"name":"agent","score":3.5}`), &row))
	data, err := json.Marshal(row)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"agent","score":3.5}`, string(data))

	var name string
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
	assert.ErrorIs(t, json.Unmarshal([]byte(`{"score":"bad"}`), &row), ErrInvalidValue)
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
}

func TestTableWALRecovery(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	options := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour)}
	writerStore := mustStore(t, "s3://table-test/wal-recovery", options...)
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, receipt := writer.Write(ctx, "custom-id", func(row *Row) error {
		return row.Set("name", "recovered")
	})
	require.NoError(t, receipt.err)
	require.NotNil(t, receipt.done)
	require.NoError(t, writer.wal.Close())

	readerStore := mustStore(t, "s3://table-test/wal-recovery", options...)
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	assert.Equal(t, "custom-id", row.ID())
	recovered := mustRead(ctx, t, reader, "custom-id")
	name, ok := recovered.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "recovered", name)

	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestWALBackpressure(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opts := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithStorePending(2, 1<<20)}
	writer := mustStore(t, "s3://table-test/wal-budget", opts...)
	items := mustOpen(ctx, t, writer, "items", testSchema())

	// Simulate a crash with the first upload outstanding and two later writes durable.
	var entries []queued
	for i, id := range []string{"pending", "second", "third"} {
		m := mutation{ID: id, Stamp: stamp{Physical: int64(i + 1), Actor: "actor"}, Existence: existenceVisible,
			Field: nameField, Value: cell{Type: column.Text, Text: id}}
		data, err := codec.Pack(objectMutation, m)
		require.NoError(t, err)
		_, err = items.wal.Append(data)
		require.NoError(t, err)
		entries = append(entries, queued{Mutation: m})
	}
	durable, err := items.prepare(entries[1:], 0)
	require.NoError(t, err)
	require.NoError(t, writer.storage.Write(ctx, durable.key, durable.data))
	require.NoError(t, writer.Close(ctx))

	// Even the first record must fit. A failed open must leave the log recoverable.
	small := mustStore(t, "s3://table-test/wal-budget", append(opts, WithPending(0, 1))...)
	_, err = small.Open(ctx, "items", nil)
	require.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, small.Close(ctx))

	reader := mustStore(t, "s3://table-test/wal-budget", opts...)
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	var uploaded []mutation
	reader.encodeSegment = func(seg segmentOf[queued]) ([]byte, error) {
		for _, item := range seg.Mutations {
			uploaded = append(uploaded, item.Mutation)
		}
		return codec.Pack(objectSegment, seg)
	}
	items = mustOpen(ctx, t, reader, "items", nil)
	require.NoError(t, reader.Flush(ctx))
	require.Len(t, uploaded, 1)
	assert.Equal(t, "pending", uploaded[0].ID)
	for _, entry := range entries {
		row := mustRead(ctx, t, items, entry.Mutation.ID)
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, entry.Mutation.ID, name)
	}
}

type delayedUpload struct {
	objectStore
	first   atomic.Bool
	release chan struct{}
}

func (s *delayedUpload) Write(ctx context.Context, key string, data []byte) error {
	if !s.first.Swap(true) {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.objectStore.Write(ctx, key, data)
}

func TestWALGrowth(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const limit = 512
	store := mustStore(t, "s3://table-test/wal-growth", WithBucket(bucket), WithWAL(t.TempDir()),
		WithPending(0, limit), WithFlushInterval(time.Millisecond))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	delay := &delayedUpload{objectStore: store.storage, release: make(chan struct{})}
	store.storage = delay
	release := sync.OnceFunc(func() { close(delay.release) })
	defer release()

	// Two records fit. The third would exceed the log limit even after the
	// second upload completes and frees its pending budget.
	name := strings.Repeat("x", 120)
	insert := func() Receipt {
		_, receipt := items.Insert(ctx, func(row *Row) error { return row.Set("name", name) })
		return receipt
	}
	first := insert()
	require.NoError(t, first.err)
	require.Eventually(t, delay.first.Load, time.Second, time.Millisecond)
	require.NoError(t, insert().Wait())
	require.ErrorIs(t, insert().Wait(), ErrBackpressure)
	var size int
	require.NoError(t, items.wal.Replay(ctx, func(_ wal.Position, data []byte) error {
		size += len(data)
		return nil
	}))
	assert.LessOrEqual(t, size, limit)
	release()
	require.NoError(t, first.Wait())
	require.NoError(t, insert().Wait())
}

func TestWALRollback(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/wal-rollback", WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := table.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "original")
	})
	require.NoError(t, receipt.err)
	require.NoError(t, table.wal.Close())
	pending := table.pending
	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error {
		return row.Set("name", "rejected")
	})
	require.Error(t, receipt.err)
	assert.Nil(t, receipt.done)
	assert.Equal(t, pending, table.pending)
	current := mustRead(ctx, t, table, row.ID())
	name, ok := current.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
}

func TestWALValidation(t *testing.T) {
	valid := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "actor"}, Existence: existenceVisible,
		Field: nameField, Value: cell{Type: column.Text, Text: validName}}
	for _, tc := range []struct {
		name string
		edit func(*mutation)
	}{
		{"row ID", func(m *mutation) { m.ID = "bad/id" }},
		{"clock", func(m *mutation) { m.Stamp.Physical = 0 }},
		{"actor", func(m *mutation) { m.Stamp.Actor = "" }},
		{"field", func(m *mutation) { m.Field = "missing" }},
		{"mismatched field type", func(m *mutation) { m.Value.Type = column.Real }},
		{"length", func(m *mutation) { m.Value.Text = "longer" }},
		{"existence", func(m *mutation) { m.Existence = existenceDeleted + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := valid
			tc.edit(&m)
			payload, err := codec.Pack(objectMutation, m)
			require.NoError(t, err)
			table := &Table{fields: mustFields(testSchema()), records: make(map[string]recordState),
				store: &Store{options: options{MaxValueBytes: 5, MaxStorePendingWrites: 4, MaxStorePendingBytes: 1024}}}
			assert.ErrorIs(t, table.replay(wal.Position{}, payload), ErrInvalidSegment)
			assert.Empty(t, table.records)
			assert.Empty(t, table.queue)
			assert.Zero(t, table.store.pending)
			assert.Zero(t, table.store.pendingBytes)
			assert.Zero(t, table.clock)
		})
	}
}

// BenchmarkRecovery measures opening a nearly full WAL without uploading it.
func BenchmarkRecovery(b *testing.B) {
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	store, err := New("s3://table-test/recovery", WithBucket(bucket), WithWAL(b.TempDir()))
	require.NoError(b, err)
	defer func() { assert.NoError(b, store.Close(ctx)) }()
	schema := testSchema()
	table := &Table{store: store, id: "items", fields: mustFields(schema), hash: schemaHash(schema), maxRowBytes: column.RowSizeLimit(schema, store.options.MaxValueBytes)}
	log, err := wal.OpenFor(store.options.WALDir, store.destination, store.prefix, table.id)
	require.NoError(b, err)
	value := cell{Type: column.Text, Text: strings.Repeat("x", 15<<10)}
	for i := range maxPending {
		data, err := codec.Pack(objectMutation, mutation{ID: fmt.Sprint(i), Stamp: stamp{Actor: store.actor, Physical: int64(i + 1)}, Existence: existenceVisible, Field: "name", Value: value})
		require.NoError(b, err)
		_, err = log.Stage(data)
		require.NoError(b, err)
		if (i+1)%maxGroupWrites == 0 {
			require.NoError(b, log.Commit())
		}
	}
	b.SetBytes(log.Bytes())
	require.NoError(b, log.Close())
	b.ReportAllocs()
	for b.Loop() {
		recovered, err := table.load(ctx)
		require.NoError(b, err)
		require.Equal(b, maxPending, recovered.pending)
		store.releasePending(recovered.pending, recovered.pendingBytes)
		require.NoError(b, recovered.wal.Close())
	}
}

// Each round includes concurrent admission, background uploads and a final drain.
// Latency samples cover Insert through local WAL sync.
func BenchmarkSustained(b *testing.B) {
	for _, writers := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("writers%d", writers), func(b *testing.B) {
			server, bucket := testBucket(b)
			server.SetRequestLogging(false)
			ctx := b.Context()
			store, err := New("s3://table-test/sustained", WithBucket(bucket), WithWAL(b.TempDir()), WithRefreshInterval(time.Hour))
			require.NoError(b, err)
			defer func() { assert.NoError(b, store.Close(ctx)) }()
			items, err := store.Open(ctx, "items", testSchema())
			require.NoError(b, err)
			name := strings.Repeat("x", 256)
			edit := func(row *Row) error { return row.Set("name", name) }
			const count = 2048
			b.ReportAllocs()
			var samples []time.Duration
			for b.Loop() {
				offset := len(samples)
				samples = append(samples, make([]time.Duration, count)...)
				var wg sync.WaitGroup
				for worker := range writers {
					wg.Go(func() {
						for i := worker; i < count; i += writers {
							start := time.Now()
							_, r := items.Insert(ctx, edit)
							samples[offset+i] = time.Since(start)
							if r.err != nil {
								b.Error(r.err)
								return
							}
						}
					})
				}
				wg.Wait()
				require.NoError(b, store.Flush(ctx))
			}
			slices.Sort(samples)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(len(samples)-1)*p/100])/1e3, fmt.Sprintf("p%d-us", p))
			}
			b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "writes/s")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(len(samples)), "ns/write")
		})
	}
}

// BenchmarkOutage keeps the backlog full while failed uploads retry.
func BenchmarkOutage(b *testing.B) {
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	store, err := New("s3://table-test/outage", WithBucket(bucket), WithWAL(b.TempDir()), WithRefreshInterval(time.Hour))
	require.NoError(b, err)
	items, err := store.Open(ctx, "failed-items", testSchema())
	require.NoError(b, err)
	failed := &failingUploads{objectStore: store.storage, started: make(chan string, 1)}
	store.storage = failed
	defer func() { failed.recovered.Store(true); assert.NoError(b, store.Close(ctx)) }()
	heap := func() int64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	base := heap()
	name := strings.Repeat("x", 256)
	edit := func(row *Row) error { return row.Set("name", name) }
	for range maxPending {
		_, r := items.Insert(ctx, edit)
		require.NoError(b, r.err)
	}
	select {
	case <-failed.started:
	case <-time.After(5 * time.Second):
		b.Fatal("no failed upload")
	}
	full := heap()
	for b.Loop() {
		if _, r := items.Insert(ctx, edit); r.err != ErrBackpressure {
			b.Fatalf("expected backpressure, got %v", r.err)
		}
	}
	b.ReportMetric(float64(full-base)/(1<<20), "MiB-full")
	b.ReportMetric(float64(heap()-base)/(1<<20), "MiB-end")
}

func TestTrimStatus(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	store := mustStore(t, "s3://table-test/trim", WithBucket(bucket), WithWAL(root), WithFlushInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", testSchema())
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	_, r := writeValues(t, items, ctx, "", nil)
	// Block the replacement's rename without interfering with the upload.
	dirs, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	marker := filepath.Join(root, dirs[0].Name(), "00000000000000000002.START")
	require.NoError(t, os.Mkdir(marker, 0700))
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, r.Wait())
	stats := items.Stats()
	assert.Zero(t, stats.PendingWrites)
	assert.Positive(t, stats.WALBytes)
	assert.ErrorContains(t, stats.LastError, "truncate WAL")
	require.NoError(t, os.Remove(marker))
	writeValues(t, items, ctx, "", nil)
	require.NoError(t, store.Flush(ctx))
	assert.Zero(t, items.Stats().WALBytes)
}

const (
	crashExit     = 77
	simulationURI = "s3://table-test/simulation"
)

// Each addition has its own bit in a row's score. The sum is independent
// of writer scheduling, and lost updates cannot hide behind a later Set.
type scoreEdit struct {
	ID    string
	Delta int64
}

type simulationRound struct {
	Before            map[string]int64
	Blocked, Uploaded []scoreEdit
	Compact           bool
}

func TestSimulation(t *testing.T) {
	if dir := os.Getenv("TABLE_SIM_DIR"); dir != "" {
		runSimulationRound(t, dir)
		return
	}
	seed := time.Now().UnixNano()
	if value := os.Getenv("TABLE_SIM_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseInt(value, 10, 64)
		require.NoError(t, err)
	}
	t.Logf("TABLE_SIM_SEED=%d", seed)
	rng := rand.New(rand.NewSource(seed))
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	dir := t.TempDir()
	open := func(root string) (*Store, *Table) {
		t.Helper()
		store := mustStore(t, simulationURI, WithBucket(bucket), WithWAL(root))
		items := mustOpen(ctx, t, store, "items", testSchema())
		return store, items
	}
	store, items := open("")
	var ids []string
	model := make(map[string]int64)

	// The high bits identify the row, so swapping two rows is also detectable.
	for i := range 16 {
		initial := int64(i) << 48
		row, _ := writeValues(t, items, ctx, "", map[string]any{"score": initial})
		ids = append(ids, row.ID())
		model[row.ID()] = initial
	}
	require.NoError(t, store.Close(ctx))

	// Six rounds of eight bits fit exactly in the numeric field.
	for round := range 6 {
		plan := planRound(rng, round, ids, model)
		t.Logf("round %d: %d blocked, %d uploaded, checkpoint/prune=%t", round, len(plan.Blocked), len(plan.Uploaded), plan.Compact)
		input, err := json.Marshal(plan)
		require.NoError(t, err)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSimulation$")
		cmd.Env = append(os.Environ(), "TABLE_SIM_DIR="+dir, "TABLE_SIM_URL="+server.URL())
		cmd.Stdin = bytes.NewReader(input)
		output, err := cmd.CombinedOutput()
		require.Error(t, err)
		require.NotNil(t, cmd.ProcessState, "start writer: %v", err)
		require.Equal(t, crashExit, cmd.ProcessState.ExitCode(), "round %d: %v\n%s", round, err, output)
		require.NotContains(t, string(output), "DATA RACE")

		// A later uploaded score includes all earlier edits to that row.
		remote := maps.Clone(model)
		for _, a := range plan.Blocked {
			model[a.ID] += a.Delta
		}
		for _, a := range plan.Uploaded {
			model[a.ID] += a.Delta
			remote[a.ID] = model[a.ID]
		}
		store, items = open("")
		checkScores(t, ctx, items, remote)
		require.NoError(t, store.Close(ctx))
	}

	// Recover the final WAL, drain it, then verify without access to it.
	for _, root := range []string{dir, ""} {
		store, items = open(root)
		checkScores(t, ctx, items, model)
		require.NoError(t, store.Close(ctx))
	}
}

func planRound(rng *rand.Rand, round int, ids []string, model map[string]int64) simulationRound {
	// Exercise both checkpoint paths before randomizing the remaining rounds.
	plan := simulationRound{Before: model, Compact: round == 0 || (round > 1 && rng.Intn(2) == 0)}
	for i, id := range ids {
		// Always leave at least one WAL-only row and one overlapping row.
		count := 2 + rng.Intn(7)
		split := rng.Intn(count + 1)
		switch i {
		case 0:
			split = count
		case 1:
			split = 1
		}
		for j, bit := range rng.Perm(8)[:count] {
			add := scoreEdit{id, 1 << (round*8 + bit)}
			if j < split {
				plan.Blocked = append(plan.Blocked, add)
			} else {
				plan.Uploaded = append(plan.Uploaded, add)
			}
		}
	}

	return plan
}

func checkScores(t *testing.T, ctx context.Context, items *Table, want map[string]int64) {
	t.Helper()
	seen := 0
	for row, err := range items.Each(ctx) {
		require.NoError(t, err)
		expected, exists := want[row.ID()]
		require.True(t, exists, "unexpected row %s", row.ID())
		score, ok := row.Get[int64]("score")
		require.True(t, ok)
		require.Equal(t, expected, score, "row %s, differing bits %x", row.ID(), expected^score)
		seen++
	}
	require.Equal(t, len(want), seen)
}

func runSimulationRound(t *testing.T, dir string) {
	var plan simulationRound
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&plan))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bucket := testBucketAt(os.Getenv("TABLE_SIM_URL"))
	store := mustStore(t, simulationURI, WithBucket(bucket), WithWAL(dir), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", nil)
	checkScores(t, ctx, items, plan.Before)
	require.NoError(t, store.Flush(ctx))

	faults := &simulationStorage{objectStore: store.storage, started: make(chan struct{})}
	store.storage = faults
	pending := writeScores(t, ctx, items, plan.Blocked)
	select {
	case <-faults.started:
	case <-ctx.Done():
		t.Fatal("first upload never started")
	}
	for _, r := range writeScores(t, ctx, items, plan.Uploaded) {
		require.NoError(t, r.Wait())
	}
	require.GreaterOrEqual(t, faults.attempts.Load(), int32(3))
	if plan.Compact {
		require.NoError(t, items.writeCheckpoint(ctx))
		require.NoError(t, items.prune(ctx))
		require.NoError(t, items.Refresh(ctx))
	}
	require.Equal(t, len(pending), items.Stats().PendingWrites)
	for _, r := range pending {
		select {
		case <-r.done:
			t.Fatal("acknowledged an offline upload")
		default:
		}
	}
	os.Exit(crashExit) // All local writes returned. Skip Close and every deferred cleanup.
}

func writeScores(t *testing.T, ctx context.Context, items *Table, edits []scoreEdit) []Receipt {
	t.Helper()
	receipts := make([]Receipt, len(edits))
	var wg sync.WaitGroup
	for i, a := range edits {
		wg.Go(func() {
			_, receipts[i] = items.Write(ctx, a.ID, func(row *Row) error {
				score, ok := row.Get[int64]("score")
				if !ok || score&a.Delta != 0 {
					return fmt.Errorf("unexpected score %d for %v", score, a)
				}
				return row.Set("score", score+a.Delta)
			})
		})
	}
	wg.Wait()
	for _, r := range receipts {
		require.NoError(t, r.err)
	}
	require.NoError(t, items.call(ctx, items.flushQueued))
	return receipts
}

// Keep one segment offline. Fail the next before its PUT, then lose the
// successful response so the same immutable object has to be written twice.
type simulationStorage struct {
	objectStore
	started  chan struct{}
	first    sync.Once
	offline  string
	attempts atomic.Int32
}

func (s *simulationStorage) Write(ctx context.Context, key string, data []byte) error {
	s.first.Do(func() {
		s.offline = key
		close(s.started)
	})
	if key == s.offline {
		<-ctx.Done()
		return ctx.Err()
	}
	attempt := s.attempts.Add(1)
	if attempt == 1 {
		return errors.New("disconnected before PUT")
	}
	if err := s.objectStore.Write(ctx, key, data); err != nil {
		return err
	}
	if attempt == 2 {
		return errors.New("lost PUT response")
	}
	return nil
}

const crashURI = "s3://table-test/group-crash"

// Keep the acknowledgment ledger and the mock bucket outside the doomed process.
func TestGroupCrash(t *testing.T) {
	if dir := os.Getenv("TABLE_CRASH_DIR"); dir != "" {
		runCrashWriter(t, dir)
		return
	}
	for _, mode := range []string{"local", "uploading"} {
		t.Run(mode, func(t *testing.T) {
			server, bucket := testBucket(t)
			// The mock's streaming handler rejects interrupted PUTs. Its logging
			// adapter can expose a partial object when the client is killed.
			server.SetRequestLogging(false)
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGroupCrash$")
			cmd.Env = append(os.Environ(), "TABLE_CRASH_DIR="+dir, "TABLE_CRASH_URL="+server.URL(), "TABLE_CRASH_MODE="+mode)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, cmd.Start())
			acks := make(map[string]string)
			remote := make(map[string]string)
			reader := bufio.NewReader(out)
			killed := false
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					break // Ignore a partial line at the instant of the kill.
				}
				if strings.HasPrefix(line, "S3 ") {
					id := strings.TrimSpace(line[3:])
					remote[id] = acks[id]
					continue
				}
				if !strings.HasPrefix(line, "ACK ") {
					t.Log(line)
					continue
				}
				id, value, _ := strings.Cut(strings.TrimSpace(line[4:]), " ")
				acks[id] = value
				if !killed && len(acks) >= 512 {
					killed = cmd.Process.Kill() == nil
				}
			}
			err = cmd.Wait()
			require.True(t, killed, "writer exited before kill: %v %s", err, stderr.String())
			require.Error(t, err)
			require.NoError(t, ctx.Err())
			require.NotContains(t, stderr.String(), "DATA RACE")

			// Check remote receipts before replay can repair a missing upload.
			// Extra rows may have synced before the kill.
			check := func(root string, expected map[string]string) {
				t.Helper()
				store := mustStore(t, crashURI, WithBucket(bucket), WithWAL(root))
				items := mustOpen(ctx, t, store, "items", nil)
				for id, want := range expected {
					row, err := items.Read(ctx, id)
					require.NoError(t, err, id)
					got, ok := row.Get[string]("name")
					require.True(t, ok, id)
					require.Equal(t, want, got, id)
				}
				require.NoError(t, store.Close(ctx))
			}
			if mode == "uploading" {
				require.NotEmpty(t, remote)
				check("", remote)
			}
			check(dir, acks)
			check("", acks)
			t.Logf("verified %d acknowledgments, %d completed receipts", len(acks), len(remote))
		})
	}
}

func runCrashWriter(t *testing.T, dir string) {
	bucket := testBucketAt(os.Getenv("TABLE_CRASH_URL"))
	interval := time.Hour
	if os.Getenv("TABLE_CRASH_MODE") == "uploading" {
		interval = time.Millisecond
	}
	store := mustStore(t, crashURI, WithBucket(bucket), WithWAL(dir), WithFlushInterval(interval))
	ctx := t.Context()
	items := mustOpen(ctx, t, store, "items", testSchema())
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Go(func() {
			for seq := range 100 {
				value := fmt.Sprintf("%d-%d", worker, seq)
				id := ""
				if seq%2 == 0 {
					id = "custom-" + value
				}
				row, receipt := items.Write(ctx, id, func(row *Row) error { return row.Set("name", value) })
				if receipt.err != nil {
					t.Error(receipt.err)
					return
				}
				fmt.Println("ACK", row.ID(), value)
				if interval == time.Millisecond && seq%32 == 0 {
					if err := receipt.Wait(); err != nil {
						t.Error(err)
						return
					}
					fmt.Println("S3", row.ID())
				}
			}
		})
	}
	wg.Wait()
}

func TestWALDestination(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	dir := t.TempDir()
	opts := []Option{WithBucket(bucket), WithWAL(dir), WithFlushInterval(time.Hour)}
	const location = "s3://table-test/recovery"
	writer := mustStore(t, location, opts...)
	items := mustOpen(ctx, t, writer, "items", testSchema())
	row, r := writeValues(t, items, ctx, "", map[string]any{nameField: strings.Repeat("x", 512)})
	require.NoError(t, r.err)
	// Simulate a restart with a durable local write but no upload.
	writer.cancelRefresh()
	require.NoError(t, writer.stopUploads())
	_, other := testBucket(t)
	peer := mustStore(t, location, WithBucket(other), WithWAL(dir))
	assert.Zero(t, mustOpen(ctx, t, peer, "items", testSchema()).Stats().Rows)
	require.NoError(t, peer.Close(ctx))
	for _, limit := range []Option{WithMaxBatchBytes(256), WithMaxObjectBytes(256)} {
		small := mustStore(t, location, append(opts, limit)...)
		_, err := small.Open(ctx, "items", nil)
		require.ErrorIs(t, err, ErrTooLarge)
		require.NoError(t, small.Close(ctx))
	}
	restored := mustStore(t, location, WithBucket(testBucketAt(server.URL())), WithWAL(dir))
	recovered := mustOpen(ctx, t, restored, "items", nil)
	mustRead(ctx, t, historical(t, recovered, pin(t, recovered)), row.ID())
	require.NoError(t, restored.Close(ctx))
}

func TestWALAlias(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	opts := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour)}
	a := mustStore(t, "s3://table-test", opts...)
	x := mustOpen(ctx, t, a, "items", testSchema())
	row, r := writeValues(t, x, ctx, "", map[string]any{scoreField: 42})
	require.NoError(t, r.err)
	a.cancelRefresh()
	require.NoError(t, a.stopUploads())
	b := mustStore(t, "s3://table-test/.", opts...)
	y := mustOpen(ctx, t, b, "items", nil)
	mustRead(ctx, t, y, row.ID())
	c := mustStore(t, "s3://table-test/", opts...)
	_, err := c.Open(ctx, "items", nil)
	require.ErrorContains(t, err, "already open")
	require.NoError(t, b.Close(ctx))
	mustRead(ctx, t, mustOpen(ctx, t, c, "items", nil), row.ID())
	require.NoError(t, c.Close(ctx))
}
