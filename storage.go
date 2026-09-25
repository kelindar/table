package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"io/fs"
	"maps"
	"math"

	"path"
	"strings"
	"time"

	"github.com/kelindar/async"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/upload"
)

type objectStore interface {
	Read(context.Context, string) ([]byte, error)
	ReadVersion(context.Context, string) ([]byte, string, error)
	List(context.Context, string) ([]fs.DirEntry, error)
	Write(context.Context, string, []byte) error
	Create(context.Context, string, []byte) (string, bool, error)
	Replace(context.Context, string, string, []byte) (string, bool, error)
	Delete(context.Context, string) error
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
		entries, err := t.store.storage.List(ctx, t.key("segments"))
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
			data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
			switch {
			case errors.Is(err, fs.ErrNotExist):
				switch _, _, currentETag, checkpointErr := t.readCheckpointVersion(ctx); {
				case checkpointErr != nil:
					return checkpointErr
				case currentETag != startETag:
					continue scan
				}
				return fmt.Errorf("table: read segment %q: %w", name, err)
			case err != nil:
				return fmt.Errorf("table: read segment %q: %w", name, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			var seg segment
			switch err := codec.Unpack(objectSegment, data, &seg); {
			case err != nil:
				return fmt.Errorf("table: decode segment %q: %w", name, err)
			case seg.ID != strings.TrimSuffix(name, ".bin"):
				return fmt.Errorf("table: unsupported segment %q", name)
			case seg.SchemaHash != t.hash:
				return fmt.Errorf("table: segment %q has a different schema", name)
			}
			if err := t.validateSegment(seg); err != nil {
				return fmt.Errorf("table: validate segment %q: %w", name, err)
			}
			t.mu.Lock()
			for _, m := range seg.Mutations {
				if err := t.apply(m); err != nil {
					t.mu.Unlock()
					return fmt.Errorf("table: apply segment %q: %w", name, err)
				}
				t.observe(m.Stamp)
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
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.lastRefresh, t.refreshErr
}

func (t *Table) recordRefresh(err error) {
	if errors.Is(err, context.Canceled) && t.store.state.Load() != storeOpen {
		return
	}
	t.mu.Lock()
	t.refreshErr = err
	if err == nil {
		t.lastRefresh = time.Now()
	}
	t.mu.Unlock()
}

func (t *Table) segmentKnown(name string) bool {
	t.mu.RLock()
	_, known := t.known[name]
	t.mu.RUnlock()
	return known
}

func (t *Table) validateSegment(seg segment) error {
	if !identity.Valid(seg.ID) || len(seg.Mutations) == 0 {
		return ErrInvalidSegment
	}
	for _, m := range seg.Mutations {
		switch {
		case validateID(m.ID) != nil || !validStamp(m.Stamp) || m.Existence > existenceDeleted,
			m.Field != "" && len(m.Values) != 0 || m.Existence == existenceUnchanged && m.Field == "" && len(m.Values) == 0,
			m.Field == "" && m.Value != (cell{}):
			return ErrInvalidSegment
		case m.Field != "":
			if err := t.validateValue(m.Field, m.Value); err != nil {
				return err
			}
		}
		for field, value := range m.Values {
			if err := t.validateValue(field, value); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Table) validateValue(id string, value cell) error {
	field, ok := t.fields[id]
	if !ok || value.Type != field.Type {
		return ErrInvalidSegment
	}
	switch value.Type {
	case TypeText, TypeSelect:
		if value.Number != 0 || value.Date != 0 {
			return ErrInvalidSegment
		}
	case TypeNumber:
		if math.IsNaN(value.Number) || math.IsInf(value.Number, 0) || value.Text != "" || value.Date != 0 {
			return ErrInvalidSegment
		}
	case TypeDate:
		if value.Text != "" || value.Number != 0 {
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
				t.requeue(batches[i:])
				return err
			}
			work := []batch{b}
			if b.key == "" || b.data == nil {
				prepared, err := t.prepareMany(b.items)
				if err != nil {
					t.requeue(batches[i:])
					return err
				}
				work = prepared
			}
			for j := range work {
				if err := t.uploadBatch(ctx, &work[j]); err != nil {
					remaining := append(work[j:], batches[i+1:]...)
					t.requeue(remaining)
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
		switch {
		case err != nil:
			t.requeue([]batch{{items: items}})
		default:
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
			t.requeue([]batch{retry})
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
	seg := segment{ID: id, SchemaHash: t.hash, Mutations: mutations}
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
	return batch{key: path.Join(t.key("segments"), id+".bin"), data: data, items: items}, nil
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
			t.requeue([]batch{b})
			return struct{}{}, nil
		}
		t.complete(b)
		return struct{}{}, nil
	})
	if err := t.store.uploads.Enqueue(t.store.ctx, task); err != nil {
		t.uploadDone()
		t.requeue([]batch{b})
	}
}

func (t *Table) uploadBatch(ctx context.Context, b *batch) error {
	err := upload.Write(ctx, t.store.storage, b.key, b.data)
	if err == nil {
		return nil
	}
	return cmp.Or(ctx.Err(), err)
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

func (t *Table) requeue(batches []batch) {
	t.mu.Lock()
	t.retry = append(t.retry, batches...)
	if t.timer == nil && t.store.state.Load() != storeClosed {
		t.timer = time.AfterFunc(upload.Delay(0), t.flush)
	}
	t.mu.Unlock()
}

func (t *Table) complete(b batch) {
	t.mu.Lock()
	t.known[path.Base(b.key)] = struct{}{}
	t.pending -= len(b.items)
	var bytes int64
	for _, item := range b.items {
		bytes += item.bytes
	}
	t.pendingBytes -= bytes
	if t.pending == 0 {
		_ = t.wal.Reset()
	}
	t.store.releasePending(len(b.items), bytes)
	t.mu.Unlock()
	for _, item := range b.items {
		item.receipt.finish()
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
	data, err := s.storage.Read(ctx, s.key(id, "schema.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, 0, ErrNotFound
	case err != nil:
		return nil, 0, fmt.Errorf("table: read schema: %w", err)
	}
	schema, err := decodeSchemaObject(data)
	if err != nil {
		return nil, 0, err
	}
	return schema, schemaHash(schema), nil
}

func decodeSchemaObject(data []byte) (Schema, error) {
	var schema Schema
	if err := codec.Unpack(objectSchema, data, &schema); err != nil {
		return nil, fmt.Errorf("table: decode schema: %w", err)
	}
	if err := schema.validate(); err != nil {
		return nil, err
	}
	return schema, nil
}

func (s *Store) key(id, suffix string) string {
	return path.Join(s.prefix, "tables", id, suffix)
}

func (t *Table) key(suffix string) string {
	return t.store.key(t.id, suffix)
}

func (t *Table) mutationFits(m mutation) bool {
	seg := segment{ID: "xxxxxxxxxxxxxxxxxxxxxx", SchemaHash: t.hash, Mutations: []mutation{m}}
	data, err := codec.Pack(objectSegment, seg)
	return err == nil && int64(len(data)) <= t.batchLimit()
}

func (t *Table) batchLimit() int64 {
	return min(t.store.options.MaxBatchBytes, t.store.options.MaxObjectBytes)
}
