package table

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"math/rand"
	"path"
	"strings"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

type objectStore interface {
	read(context.Context, string) ([]byte, error)
	readVersion(context.Context, string) ([]byte, string, error)
	list(context.Context, string) ([]fs.DirEntry, error)
	write(context.Context, string, []byte) error
	create(context.Context, string, []byte) (string, bool, error)
	replace(context.Context, string, string, []byte) (string, bool, error)
	delete(context.Context, string) error
}

type s3Objects struct {
	bucket         *s3.Bucket
	maxObjectBytes int64
}

func (s s3Objects) read(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.readVersion(ctx, key)
	return data, err
}

func (s s3Objects) readVersion(ctx context.Context, key string) ([]byte, string, error) {
	f, err := s.bucket.OpenContext(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	if info.Size() > s.maxObjectBytes {
		return nil, "", ErrTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(f, s.maxObjectBytes+1))
	if err != nil {
		return nil, "", err
	}
	if int64(len(data)) > s.maxObjectBytes {
		return nil, "", ErrTooLarge
	}
	file, ok := f.(*s3.File)
	if !ok {
		return data, "", nil
	}
	return data, file.Reader.ETag, nil
}

func (s s3Objects) list(ctx context.Context, key string) ([]fs.DirEntry, error) {
	var entries []fs.DirEntry
	for entry, err := range s.bucket.List(ctx, key) {
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (s s3Objects) write(ctx context.Context, key string, data []byte) error {
	if int64(len(data)) > s.maxObjectBytes {
		return ErrTooLarge
	}
	_, err := s.bucket.Write(ctx, key, data)
	return err
}

func (s s3Objects) create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if int64(len(data)) > s.maxObjectBytes {
		return "", false, ErrTooLarge
	}
	return s.bucket.WriteIf(ctx, key, data, s3.IfNoneMatch("*"))
}

func (s s3Objects) replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if int64(len(data)) > s.maxObjectBytes {
		return "", false, ErrTooLarge
	}
	return s.bucket.WriteIf(ctx, key, data, s3.IfMatch(etag))
}

func (s s3Objects) delete(ctx context.Context, key string) error {
	return s.bucket.Delete(ctx, key)
}

// Refresh merges every new immutable segment currently visible in S3.
func (t *Table) Refresh(ctx context.Context) (err error) {
	defer func() { t.recordRefresh(err) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	t.refresh.Lock()
	defer t.refresh.Unlock()
	if err := t.loadSchema(ctx); err != nil {
		return err
	}
scan:
	for {
		_, _, startETag, err := t.readCheckpointVersion(ctx)
		if err != nil {
			return err
		}
		if err := t.loadCheckpoint(ctx); err != nil {
			return err
		}
		entries, err := t.store.storage.list(ctx, t.key("segments"))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: list segments: %w", err)
		}
		known := make(map[string]struct{}, len(entries))
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".bin") {
				continue
			}
			known[name] = struct{}{}
			if t.segmentKnown(name) {
				continue
			}
			data, err := t.store.storage.read(ctx, t.key(path.Join("segments", name)))
			if errors.Is(err, fs.ErrNotExist) {
				_, _, currentETag, checkpointErr := t.readCheckpointVersion(ctx)
				if checkpointErr != nil {
					return checkpointErr
				}
				if currentETag != startETag {
					continue scan
				}
				return fmt.Errorf("table: read segment %q: %w", name, err)
			}
			if err != nil {
				return fmt.Errorf("table: read segment %q: %w", name, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var seg segment
			if err := codec.Unpack(objectSegment, data, &seg); err != nil {
				return fmt.Errorf("table: decode segment %q: %w", name, err)
			}
			if seg.Version != formatVersion || seg.ID != strings.TrimSuffix(name, ".bin") {
				return fmt.Errorf("table: unsupported segment %q", name)
			}
			if seg.SchemaHash != 0 && seg.SchemaHash != t.hash {
				return fmt.Errorf("table: segment %q has a different schema", name)
			}
			if err := t.validateSegment(seg); err != nil {
				return fmt.Errorf("table: validate segment %q: %w", name, err)
			}
			t.mu.Lock()
			for _, m := range seg.Mutations {
				t.observe(m.Stamp)
				t.apply(m)
			}
			t.known[name] = struct{}{}
			t.mu.Unlock()
		}
		_, _, endETag, err := t.readCheckpointVersion(ctx)
		if err != nil {
			return err
		}
		if startETag == endETag {
			t.mu.Lock()
			// Retain only listed objects so pruned segment IDs do not accumulate locally.
			t.known = known
			t.mu.Unlock()
			return nil
		}
	}
}

// RefreshStatus reports the last successful refresh time and most recent error.
func (t *Table) RefreshStatus() (time.Time, error) {
	t.statusMu.RLock()
	defer t.statusMu.RUnlock()
	return t.lastRefresh, t.refreshErr
}

func (t *Table) recordRefresh(err error) {
	if errors.Is(err, context.Canceled) && t.store.state.Load() != storeOpen {
		return
	}
	t.statusMu.Lock()
	if err == nil {
		t.lastRefresh = time.Now()
		t.refreshErr = nil
	} else {
		t.refreshErr = err
	}
	t.statusMu.Unlock()
}

func (t *Table) segmentKnown(name string) bool {
	t.mu.RLock()
	_, known := t.known[name]
	t.mu.RUnlock()
	return known
}

func (t *Table) validateSegment(seg segment) error {
	if !identity.Valid(seg.ID) || seg.CreatedAt <= 0 || len(seg.Mutations) == 0 {
		return ErrInvalidSegment
	}
	for _, m := range seg.Mutations {
		if validateID(m.ID) != nil || !validStamp(m.Stamp) {
			return ErrInvalidSegment
		}
		if m.Field != "" && len(m.Values) != 0 || !m.SetExist && m.Field == "" && len(m.Values) == 0 {
			return ErrInvalidSegment
		}
		if m.Field == "" && m.Value != (stampedValue{}) {
			return ErrInvalidSegment
		}
		if m.Field != "" {
			if err := t.validateValue(m.Field, m.Value, m.Stamp); err != nil {
				return err
			}
		}
		for field, value := range m.Values {
			if err := t.validateValue(field, value, m.Stamp); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Table) validateValue(id string, value stampedValue, stamp stamp) error {
	field, ok := t.fields[id]
	if !ok || value.Stamp != stamp || !validStamp(value.Stamp) || value.Value.Type != field.Type {
		return ErrInvalidSegment
	}
	cell := value.Value
	switch cell.Type {
	case TypeText:
		if cell.Number != 0 || cell.Date != 0 || cell.Select != "" {
			return ErrInvalidSegment
		}
	case TypeNumber:
		if math.IsNaN(cell.Number) || math.IsInf(cell.Number, 0) || cell.Text != "" || cell.Date != 0 || cell.Select != "" {
			return ErrInvalidSegment
		}
	case TypeDate:
		if cell.Text != "" || cell.Number != 0 || cell.Select != "" {
			return ErrInvalidSegment
		}
	case TypeSelect:
		if cell.Text != "" || cell.Number != 0 || cell.Date != 0 {
			return ErrInvalidSegment
		}
	default:
		return ErrInvalidSegment
	}
	return nil
}

func validStamp(s stamp) bool {
	return s.Physical > 0 && identity.Valid(s.Actor)
}

func (t *Table) sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.flushMu.Lock()
	defer t.flushMu.Unlock()
	t.mu.Lock()
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	t.mu.Unlock()
	t.flushLocked()
	if err := t.waitUploads(ctx); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		t.mu.Lock()
		batches := t.retry
		t.retry = nil
		t.mu.Unlock()
		if len(batches) == 0 {
			return nil
		}
		for i, b := range batches {
			if err := ctx.Err(); err != nil {
				t.requeue(batches[i:], err)
				return err
			}
			work := []batch{b}
			if b.key == "" || b.data == nil {
				prepared, err := t.prepareMany(b.items)
				if err != nil {
					t.requeue(batches[i:], err)
					return err
				}
				work = prepared
			}
			for j := range work {
				if err := t.uploadBatch(ctx, &work[j]); err != nil {
					remaining := append(work[j:], batches[i+1:]...)
					t.requeue(remaining, work[j].err)
					return err
				}
				t.complete(work[j])
			}
		}
	}
}

func (t *Table) waitUploads(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.RLock()
	done := t.uploadsDone
	count := t.uploads
	t.mu.RUnlock()
	if count == 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

func (t *Table) flush() {
	t.flushMu.Lock()
	t.flushLocked()
	t.flushMu.Unlock()
}

func (t *Table) flushLocked() {
	t.mu.Lock()
	items := t.queue
	t.queue = nil
	t.queueBytes = 0
	t.timer = nil
	retries := t.retry
	t.retry = nil
	t.mu.Unlock()
	if len(items) > 0 {
		batches, err := t.prepareMany(items)
		if err != nil {
			t.requeue([]batch{{items: items}}, err)
		} else {
			for _, b := range batches {
				t.start(b)
			}
		}
	}
	for _, retry := range retries {
		if retry.key != "" && retry.data != nil {
			t.start(retry)
			continue
		}
		batches, err := t.prepareMany(retry.items)
		if err != nil {
			t.requeue([]batch{retry}, err)
			continue
		}
		for _, b := range batches {
			t.start(b)
		}
	}
}

func (t *Table) prepare(items []queued) (batch, error) {
	newID := identity.New
	if t.store.newSegmentID != nil {
		newID = t.store.newSegmentID
	}
	id, err := newID()
	if err != nil {
		return batch{}, err
	}
	mutations := make([]mutation, len(items))
	for i := range items {
		mutations[i] = items[i].mutation
	}
	seg := segment{Version: formatVersion, ID: id, SchemaHash: t.hash, CreatedAt: time.Now().UnixNano(), Mutations: mutations}
	encode := t.store.encodeSegment
	if encode == nil {
		encode = func(seg segment) ([]byte, error) { return codec.Pack(objectSegment, seg) }
	}
	data, err := encode(seg)
	if err != nil {
		return batch{}, err
	}
	if int64(len(data)) > t.batchLimit() {
		return batch{}, ErrTooLarge
	}
	return batch{id: id, key: path.Join(t.key("segments"), id+".bin"), data: data, items: items}, nil
}

func (t *Table) prepareMany(items []queued) ([]batch, error) {
	limit := t.batchLimit()
	var groups [][]queued
	var group []queued
	var size int64
	for _, item := range items {
		if len(group) > 0 && size+item.bytes+batchOverhead > limit {
			groups = append(groups, group)
			group = nil
			size = 0
		}
		group = append(group, item)
		size += item.bytes
	}
	if len(group) > 0 {
		groups = append(groups, group)
	}
	batches := make([]batch, 0, len(groups))
	for _, group := range groups {
		b, err := t.prepare(group)
		if err == nil {
			batches = append(batches, b)
			continue
		}
		if !errors.Is(err, ErrTooLarge) || len(group) == 1 {
			return nil, err
		}
		mid := len(group) / 2
		left, leftErr := t.prepareMany(group[:mid])
		if leftErr != nil {
			return nil, leftErr
		}
		right, rightErr := t.prepareMany(group[mid:])
		if rightErr != nil {
			return nil, rightErr
		}
		batches = append(batches, left...)
		batches = append(batches, right...)
	}
	return batches, nil
}

func (t *Table) start(b batch) {
	t.uploadStart()
	task := async.NewTask(func(ctx context.Context) (struct{}, error) {
		defer t.uploadDone()
		if err := t.uploadBatch(ctx, &b); err != nil {
			t.requeue([]batch{b}, b.err)
			return struct{}{}, nil
		}
		t.complete(b)
		return struct{}{}, nil
	})
	if err := t.store.enqueue(t.store.ctx, task); err != nil {
		t.uploadDone()
		t.requeue([]batch{b}, err)
	}
}

func (t *Table) uploadBatch(ctx context.Context, b *batch) error {
	for attempt := 0; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
		err := t.store.storage.write(attemptCtx, b.key, b.data)
		cancel()
		if err == nil {
			b.err = nil
			return nil
		}
		b.err = err
		if ctx.Err() != nil || !waitRetry(ctx, retryDelay(attempt)) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
}

func retryDelay(attempt int) time.Duration {
	attempt = min(attempt, 7)
	base := 10 * time.Millisecond << attempt
	return base/2 + time.Duration(rand.Int63n(int64(base/2)+1))
}

func waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (t *Table) uploadStart() {
	t.mu.Lock()
	if t.uploads == 0 {
		t.uploadsDone = make(chan struct{})
	}
	t.uploads++
	t.mu.Unlock()
}

func (t *Table) uploadDone() {
	t.mu.Lock()
	t.uploads--
	if t.uploads == 0 {
		close(t.uploadsDone)
	}
	t.mu.Unlock()
}

func (t *Table) requeue(batches []batch, err error) {
	t.mu.Lock()
	for i := range batches {
		batches[i].err = err
	}
	t.retry = append(t.retry, batches...)
	if t.timer == nil && t.store.state.Load() != storeClosed {
		t.timer = time.AfterFunc(retryDelay(0), t.flush)
	}
	t.mu.Unlock()
}

func (t *Table) complete(b batch) {
	t.mu.Lock()
	t.known[b.id+".bin"] = struct{}{}
	t.pending -= len(b.items)
	var accountedWrites int
	var accountedBytes int64
	for _, item := range b.items {
		if item.accounted {
			accountedWrites++
			accountedBytes += item.bytes
		}
	}
	t.pendingBytes -= accountedBytes
	resetWAL := t.pending == 0 && len(t.queue) == 0 && len(t.retry) == 0
	if resetWAL {
		_ = t.wal.Reset()
	}
	t.store.releasePending(accountedWrites, accountedBytes)
	t.mu.Unlock()
	for _, item := range b.items {
		item.receipt.finish(nil)
	}
}

func (t *Table) loadSchema(ctx context.Context) error {
	schema, hash, err := t.store.readSchema(ctx, t.id)
	if err != nil {
		return err
	}
	if !maps.Equal(t.fields, schema) || hash != t.hash {
		return ErrInvalidSchema
	}
	return nil
}

func (s *Store) readSchema(ctx context.Context, id string) (Schema, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	data, err := s.storage.read(ctx, s.key(id, "schema.bin"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, 0, ErrNotFound
	}
	if err != nil {
		return nil, 0, fmt.Errorf("table: read schema: %w", err)
	}
	stored, err := decodeSchemaObject(data)
	return stored.Schema, stored.Hash, err
}

func decodeSchemaObject(data []byte) (diskSchema, error) {
	var stored diskSchema
	if err := codec.Unpack(objectSchema, data, &stored); err != nil {
		return diskSchema{}, fmt.Errorf("table: decode schema: %w", err)
	}
	if stored.Version != formatVersion {
		return diskSchema{}, errors.New("table: unsupported schema version")
	}
	if err := stored.Schema.validate(); err != nil {
		return diskSchema{}, err
	}
	if stored.Hash != schemaHash(stored.Schema) {
		return diskSchema{}, ErrInvalidSchema
	}
	return stored, nil
}

func (s *Store) key(id, suffix string) string {
	return path.Join(s.prefix, "tables", id, suffix)
}

func (t *Table) key(suffix string) string {
	return t.store.key(t.id, suffix)
}

func (t *Table) mutationFits(m mutation) bool {
	seg := segment{Version: formatVersion, ID: "xxxxxxxxxxxxxxxxxxxxxx", SchemaHash: t.hash, CreatedAt: time.Now().UnixNano(), Mutations: []mutation{m}}
	data, err := codec.Pack(objectSegment, seg)
	return err == nil && int64(len(data)) <= t.batchLimit()
}

func (t *Table) batchLimit() int64 {
	return min(t.options.MaxBatchBytes, t.options.MaxObjectBytes)
}
