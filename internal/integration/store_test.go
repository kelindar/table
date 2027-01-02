package integration

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreLimit(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []api.Option{api.WithBucket(bucket), api.WithMaxObjectBytes(math.MaxInt64)}
	writer := mustStore(t, "s3://table-test/store-limit", opts...)
	t.Cleanup(func() { assert.NoError(t, writer.Close(ctx)) })
	table := mustOpen(ctx, t, writer, "items", testSchema())
	created, receipt := table.Insert(ctx, func(row *api.Row) error { return row.Set(nameField, "retained") })
	require.NoError(t, receipt.Wait())
	require.NoError(t, writer.Close(ctx))

	reader := mustStore(t, "s3://table-test/store-limit", opts...)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	opened := mustOpen(ctx, t, reader, "items", nil)
	assert.Equal(t, testSchema(), opened.Schema())
	row := mustRead(ctx, t, opened, created.ID())
	value, ok := row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "retained", value)
}

func TestTableWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	first := mustStore(t, "s3://table-test/shared", api.WithBucket(bucket))
	second := mustStore(t, "s3://table-test/shared", api.WithBucket(bucket))
	t1 := mustOpen(ctx, t, first, "items", testSchema())
	t2 := mustOpen(ctx, t, second, "items", nil)

	row1, r1 := writeValues(ctx, t, t1, "", map[string]any{nameField: "one"})
	row2, r2 := writeValues(ctx, t, t2, "", map[string]any{nameField: "two"})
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
	mustRead(ctx, t, t1, id2)
	_, r1 = writeValues(ctx, t, t1, id1, map[string]any{nameField: "first"})
	_, r2 = writeValues(ctx, t, t2, id1, map[string]any{scoreField: 9})
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	record := mustRead(ctx, t, t1, id1)
	name, ok := record.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "first", name)
	score, ok := record.Get[float64](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 9.0, score)
}

func TestStoreManyTables(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/many", api.WithBucket(bucket))
	const count = 24
	for i := 0; i < count; i++ {
		table := mustOpen(ctx, t, store, fmt.Sprintf("items-%d", i), testSchema())
		_, receipt := writeValues(ctx, t, table, "", map[string]any{scoreField: float64(i)})
		require.NoError(t, receipt.Wait())
	}
	require.NoError(t, store.Flush(ctx))
	other := mustStore(t, "s3://table-test/many", api.WithBucket(bucket))
	for i := 0; i < count; i++ {
		table := mustOpen(ctx, t, other, fmt.Sprintf("items-%d", i), nil)
		seen := 0
		for row, err := range table.Each(ctx) {
			require.NoError(t, err)
			seen++
			score, ok := row.Get[float64](scoreField)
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
	store := mustStore(t, "s3://table-test/concurrent-close", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := writeValues(ctx, t, table, "", map[string]any{scoreField: float64(1)})

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { assert.NoError(t, store.Close(ctx)) })
	}
	wg.Wait()
	assert.NoError(t, receipt.Wait())
	assert.ErrorIs(t, store.Flush(ctx), api.ErrClosed)
}

func testConcurrentWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const writerCount = 6
	const rowsPerWriter = 24
	// Refresh explicitly below. Periodic polling would issue a second set
	// of reads under load and race the test's controlled refresh points.
	open := func(schema api.Schema) *api.Table {
		t.Helper()
		store := mustStore(t, "s3://table-test/stress", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items := mustOpen(ctx, t, store, "items", schema)
		return items
	}
	tables := make([]*api.Table, writerCount)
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
			insertRows(ctx, t, table, writer, ids[writer*rowsPerWriter:(writer+1)*rowsPerWriter])
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			pollRows(ctx, t, reader)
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

	checkSharedRow(ctx, t, tables, reader, firstID)
}

func checkSharedRow(ctx context.Context, t *testing.T, tables []*api.Table, reader *api.Table, firstID string) {
	t.Helper()
	var wg sync.WaitGroup
	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	for writer, table := range tables {
		wg.Go(func() {
			_, receipt := table.Write(ctx, firstID, func(row *api.Row) error {
				return row.Set(scoreField, float64(writer))
			})
			assert.NoError(t, receipt.Wait())
		})
	}
	wg.Wait()
	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	require.NoError(t, reader.Refresh(ctx))
	final := mustRead(ctx, t, reader, firstID)
	score, ok := final.Get[float64](scoreField)
	require.True(t, ok)
	assert.GreaterOrEqual(t, score, float64(0))
	assert.Less(t, score, float64(len(tables)))
}

func insertRows(ctx context.Context, t *testing.T, table *api.Table, writer int, ids []string) {
	t.Helper()
	for n := range ids {
		created, receipt := table.Write(ctx, "", func(row *api.Row) error {
			if err := row.Set(nameField, fmt.Sprintf("writer-%d-row-%d", writer, n)); err != nil {
				return err
			}
			return row.Set(scoreField, float64(n))
		})
		assert.NoError(t, receipt.Wait())
		ids[n] = created.ID()
	}
}

func pollRows(ctx context.Context, t *testing.T, reader *api.Table) {
	t.Helper()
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
	store := mustStore(t, "s3://table-test/ambient")
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", api.Schema{nameField: "TEXT"})
	row, receipt := table.Write(ctx, "", func(row *api.Row) error {
		return row.Set(nameField, "notebook")
	})
	require.NoError(t, receipt.Wait())

	other := mustStore(t, "s3://table-test/ambient")
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	opened := mustOpen(ctx, t, other, "items", nil)
	loaded := mustRead(ctx, t, opened, row.ID())
	name, ok := loaded.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)
}

func TestIsNotFound(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil"},
		{name: "direct match", err: api.ErrNotFound, want: true},
		{name: "wrapped", err: fmt.Errorf("read: %w", api.ErrNotFound), want: true},
		{name: "joined", err: errors.Join(api.ErrClosed, api.ErrNotFound), want: true},
		{name: "same message", err: errors.New(api.ErrNotFound.Error())},
		{name: "invalid ID", err: api.ErrInvalidID},
		{name: "closed", err: api.ErrClosed},
		{name: "canceled", err: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, api.IsNotFound(test.err))
		})
	}
}

func TestCloseAdmission(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/close", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

	const n = 256
	start := make(chan struct{})
	var wg sync.WaitGroup
	receipts := make([]api.Receipt, n)
	for i := range receipts {
		wg.Go(func() {
			<-start
			_, receipts[i] = table.Write(ctx, "", func(*api.Row) error { return nil })
		})
	}
	close(start)
	err := store.Close(ctx)
	wg.Wait()
	require.NoError(t, err)
	accepted := 0
	for _, receipt := range receipts {
		err := receipt.Wait()
		if errors.Is(err, api.ErrClosed) {
			continue
		}
		require.NoError(t, err)
		accepted++
	}

	other := mustStore(t, "s3://table-test/close", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	reloaded := mustOpen(ctx, t, other, "items", nil)
	seen := 0
	for _, err := range reloaded.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, accepted, seen)
}

// Keep refresh and flush running while the writers race Close.
func raceStoreClose(t *testing.T, reader *api.Table, writerStore *api.Store) func() {
	t.Helper()
	ctx := context.Background()
	ready := make(chan error, 2)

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
		assert.ErrorIs(t, err, api.ErrClosed)
	})
	for range 2 {
		assert.NoError(t, <-ready)
	}
	return func() {
		close(stop)
		background.Wait()
	}
}

func incrementUntilClosed(t *testing.T, writer *api.Table, id string, ready chan<- error, resume <-chan struct{}) (pending []api.Receipt) {
	ctx := context.Background()
	for i := range 20 {
		row, next := writer.Write(ctx, id, func(r *api.Row) error {
			value, ok := r.Get[int](scoreField)
			if !ok {
				return api.ErrInvalidValue
			}
			return r.Set(scoreField, value+1)
		})
		var err error
		if row.ID() == "" {
			err = next.Wait()
		}
		if i == 0 {
			ready <- err
			select {
			case <-resume:
			case <-t.Context().Done():
				return
			}
		}
		if errors.Is(err, api.ErrClosed) {
			return
		}
		pending = append(pending, next)
	}
	return pending
}

func TestConcurrentLifecycle(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/concurrent-shutdown", api.WithBucket(bucket), api.WithWAL(t.TempDir()))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, receipt := writeValues(ctx, t, writer, "", map[string]any{scoreField: 0})
	require.NoError(t, receipt.Wait())
	readerStore := mustStore(t, "s3://table-test/concurrent-shutdown", api.WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)

	// All writers must admit one increment before shutdown can race the rest.
	const writers = 4
	start, resume := make(chan struct{}), make(chan struct{})
	ready := make(chan error, writers)
	var pending [writers][]api.Receipt
	var group sync.WaitGroup
	for w := range writers {
		group.Go(func() {
			<-start
			pending[w] = incrementUntilClosed(t, writer, row.ID(), ready, resume)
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

	stop := raceStoreClose(t, reader, writerStore)
	close(resume)
	err := writerStore.Close(ctx)
	group.Wait()
	stop()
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
	for _, table := range []*api.Table{writer, reader} {
		got := mustRead(ctx, t, table, row.ID())
		score, ok := got.Get[int](scoreField)
		require.True(t, ok)
		assert.Equal(t, successful, score)
	}
	require.NoError(t, readerStore.Close(ctx))
}

func fileLocation(dir string) string {
	path := "/" + strings.TrimPrefix(filepath.ToSlash(dir), "/")
	return (&url.URL{Scheme: "file", Path: path}).String()
}

func TestMemoryIsolation(t *testing.T) {
	ctx := t.Context()
	first := mustStore(t, ":memory:")
	defer func() { assert.NoError(t, first.Close(ctx)) }()
	items := mustOpen(ctx, t, first, "items", testSchema())
	_, receipt := items.Write(ctx, "a", func(row *api.Row) error { return row.Set(scoreField, 1) })
	require.NoError(t, first.Flush(ctx))
	require.NoError(t, receipt.Wait())
	ids, err := first.Tables(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"items"}, ids)

	second := mustStore(t, ":memory:")
	defer func() { assert.NoError(t, second.Close(ctx)) }()
	ids, err = second.Tables(ctx)
	require.NoError(t, err)
	assert.Empty(t, ids)
}

func TestFileWriters(t *testing.T) {
	t.Run("resident", func(t *testing.T) { testFileWriters(t, 0) })
	t.Run("paged", func(t *testing.T) { testFileWriters(t, 1<<20) })
}

func testFileWriters(t *testing.T, budget int64) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	location := fileLocation(t.TempDir())
	first := mustStore(t, location, api.WithFlushInterval(time.Millisecond), api.WithMaxMemory(budget))
	second := mustStore(t, location, api.WithFlushInterval(time.Millisecond), api.WithMaxMemory(budget))
	tables := []*api.Table{mustOpen(ctx, t, first, "items", testSchema()), mustOpen(ctx, t, second, "items", nil)}
	const count = 64
	var writers sync.WaitGroup
	for i := range count {
		writers.Go(func() {
			_, receipt := tables[i%2].Write(ctx, strconv.Itoa(i), func(row *api.Row) error {
				return row.Set(scoreField, i)
			})
			assert.NoError(t, receipt.Wait())
		})
	}
	writers.Wait()
	require.NoError(t, first.Close(ctx))
	require.NoError(t, second.Close(ctx))

	reader := mustStore(t, location)
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items := mustOpen(ctx, t, reader, "items", nil)
	for i := range count {
		row := mustRead(ctx, t, items, strconv.Itoa(i))
		score, ok := row.Get[int](scoreField)
		assert.True(t, ok)
		assert.Equal(t, i, score)
	}
}

func seedPages(t *testing.T, location string) {
	t.Helper()
	ctx := t.Context()
	seed := mustStore(t, location)
	schema := testSchema()
	schema["active"] = booleanType
	items := mustOpen(ctx, t, seed, "items", schema)
	for i, name := range []string{"a", "b", "a", "b"} {
		writeValues(ctx, t, items, strconv.Itoa(i), map[string]any{
			nameField: name, scoreField: i + 1, "active": i != 3,
		})
	}
	require.NoError(t, seed.Close(ctx))
}

func TestPagedQueries(t *testing.T) {
	ctx := t.Context()
	location := fileLocation(t.TempDir())
	seedPages(t, location)

	writer := mustStore(t, location, api.WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, writer.Close(ctx)) }()
	live := mustOpen(ctx, t, writer, "items", nil)
	writeValues(ctx, t, live, "0", map[string]any{scoreField: 7})
	require.NoError(t, writer.Flush(ctx))

	reader := mustStore(t, location, api.WithMaxMemory(1<<20), api.WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	view := mustOpen(ctx, t, reader, "items", nil)
	db := sql.Open(reader)
	defer func() { assert.NoError(t, db.Close()) }()
	t.Run("concurrent aggregation", func(t *testing.T) {
		var readers sync.WaitGroup
		for range 8 {
			readers.Go(func() {
				var count, sum int
				err := db.QueryRowContext(ctx, "SELECT COUNT(*), SUM(score) FROM items").Scan(&count, &sum)
				assert.NoError(t, err)
				assert.Equal(t, 4, count)
				assert.Equal(t, 16, sum)
			})
		}
		readers.Wait()
	})
	var name string
	var score int
	const projection = "SELECT name, score FROM items WHERE active = TRUE AND score > 2 ORDER BY score DESC LIMIT 1"
	require.NoError(t, db.QueryRowContext(ctx, projection).Scan(&name, &score))
	assert.Equal(t, "a", name)
	assert.Equal(t, 7, score)
	const grouped = "SELECT name, SUM(score) FROM items GROUP BY name ORDER BY SUM(score) DESC LIMIT 1"
	require.NoError(t, db.QueryRowContext(ctx, grouped).Scan(&name, &score))
	assert.Equal(t, "a", name)
	assert.Equal(t, 10, score)

	writeValues(ctx, t, live, "0", map[string]any{scoreField: 2})
	require.NoError(t, writer.Flush(ctx))
	require.NoError(t, view.Refresh(ctx))
	row := mustRead(ctx, t, view, "0")
	value, ok := row.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 2, value)
	require.NoError(t, db.QueryRowContext(ctx, projection).Scan(&name, &score))
	assert.Equal(t, 3, score)
}

func TestPagedWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	location := fileLocation(t.TempDir())
	seedPages(t, location)
	opts := []api.Option{api.WithMaxMemory(1 << 20), api.WithRefreshInterval(50 * time.Millisecond)}
	first := mustStore(t, location, append(opts, api.WithFlushInterval(time.Hour))...)
	defer func() { assert.NoError(t, first.Close(ctx)) }()
	second := mustStore(t, location, append(opts, api.WithFlushInterval(time.Millisecond))...)
	defer func() { assert.NoError(t, second.Close(ctx)) }()
	left := mustOpen(ctx, t, first, "items", nil)
	right := mustOpen(ctx, t, second, "items", nil)
	db := sql.Open(second)
	defer func() { assert.NoError(t, db.Close()) }()

	_, update := writeValues(ctx, t, left, "0", map[string]any{scoreField: 9})
	row := mustRead(ctx, t, left, "0")
	score, ok := row.Get[int](scoreField)
	require.True(t, ok)
	require.Equal(t, 9, score)
	deleted := left.Delete(ctx, "0")
	_, err := left.Read(ctx, "0")
	require.ErrorIs(t, err, api.ErrNotFound)
	restored := left.Restore(ctx, "0")
	mustRead(ctx, t, left, "0")

	// A refresh must merge the remote field without losing pending local edits.
	_, err = db.ExecContext(ctx, "UPDATE items SET name = 'remote' WHERE score = 1")
	require.NoError(t, err)
	merged := func(items *api.Table) bool {
		row, err := items.Read(ctx, "0")
		name, _ := row.Get[string](nameField)
		score, _ := row.Get[int](scoreField)
		return err == nil && name == "remote" && score == 9
	}
	require.Eventually(t, func() bool { return merged(left) }, 3*time.Second, 10*time.Millisecond)
	require.Positive(t, left.Stats().PendingWrites)
	require.NoError(t, first.Flush(ctx))
	for _, receipt := range []api.Receipt{update, deleted, restored} {
		require.NoError(t, receipt.Wait())
	}
	require.Eventually(t, func() bool { return merged(right) }, 3*time.Second, 10*time.Millisecond)
}

func TestFileRecovery(t *testing.T) {
	t.Run("resident", func(t *testing.T) { testFileRecovery(t, 0) })
	t.Run("paged", func(t *testing.T) { testFileRecovery(t, 1<<20) })
}

func testFileRecovery(t *testing.T, budget int64) {
	const crashExit = 17
	const pending, flushed = "pending", "flushed"
	ctx := t.Context()
	if root := os.Getenv("TABLE_CRASH_ROOT"); root != "" {
		store := mustStore(t, fileLocation(filepath.Join(root, "db")), api.WithMaxMemory(budget),
			api.WithWAL(filepath.Join(root, "wal")), api.WithFlushInterval(time.Hour))
		items := mustOpen(ctx, t, store, "items", testSchema())
		edit := func(row *api.Row) error { return row.Set(nameField, "book") }
		_, receipt := items.Write(ctx, flushed, edit)
		require.NoError(t, store.Flush(ctx))
		require.NoError(t, receipt.Wait())
		row, _ := items.Write(ctx, pending, edit)
		require.Equal(t, pending, row.ID())
		require.Equal(t, 1, items.Stats().PendingWrites)
		os.Exit(crashExit)
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	root := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "TABLE_CRASH_ROOT="+root)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, crashExit, exit.ExitCode(), "%s", output)

	// Check the durable segment independently before replaying the WAL.
	location := fileLocation(filepath.Join(root, "db"))
	disk := mustStore(t, location)
	items := mustOpen(ctx, t, disk, "items", nil)
	mustRead(ctx, t, items, flushed)
	_, err = items.Read(ctx, pending)
	assert.ErrorIs(t, err, api.ErrNotFound)
	require.NoError(t, disk.Close(ctx))

	recovered := mustStore(t, location, api.WithMaxMemory(budget), api.WithWAL(filepath.Join(root, "wal")))
	defer func() { assert.NoError(t, recovered.Close(ctx)) }()
	items = mustOpen(ctx, t, recovered, "items", nil)
	for _, id := range []string{flushed, pending} {
		row := mustRead(ctx, t, items, id)
		name, ok := row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "book", name)
	}
}

func TestPageErrors(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	const location = "s3://table-test/page-errors"
	writer := mustStore(t, location, api.WithBucket(bucket))
	live := mustOpen(ctx, t, writer, "items", testSchema())
	writeValues(ctx, t, live, "id", map[string]any{scoreField: 1})
	require.NoError(t, writer.Close(ctx))
	reader := mustStore(t, location, api.WithBucket(bucket), api.WithMaxMemory(1024))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items := mustOpen(ctx, t, reader, "items", nil)
	db := sql.Open(reader)
	defer func() { assert.NoError(t, db.Close()) }()
	keys := server.ListObjects("page-errors/tables/items/checkpoints/")
	require.Len(t, keys, 1)
	require.True(t, server.DeleteObject(keys[0]))
	_, err := items.Read(ctx, "id")
	require.Error(t, err)
	assert.False(t, api.IsNotFound(err))
	for _, q := range []string{"SELECT score FROM items", "SELECT SUM(score) FROM items", "SELECT COUNT(*) FROM items"} {
		var n int
		assert.ErrorContains(t, db.QueryRowContext(ctx, q).Scan(&n), "checkpoint")
	}
}
