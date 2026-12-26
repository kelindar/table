package table

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	segments "github.com/kelindar/table/internal/segment"
)

const objectSegment = segments.Kind
const batchOverhead = segments.Overhead

type segment = segments.Segment[mutation]

// Encode directly from the queue. Decoding only needs the mutations.
type segmentOf[T mutation | queued] = segments.Segment[T]

func (t *Table) mergeSegment(name string, seg segment) error {
	for _, m := range seg.Mutations {
		if err := t.apply(m); err != nil {
			return fmt.Errorf("table: apply segment %q: %w", name, err)
		}
		t.observe(m.Stamp)
	}
	t.known[name] = segmentState{generation: t.generation}
	return nil
}

func (t *Table) readSegment(ctx context.Context, name string) (segment, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
	if err != nil {
		return segment{}, fmt.Errorf("table: read segment %q: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return segment{}, err
	}
	var seg segment
	switch err := codec.Unpack(objectSegment, data, &seg); {
	case err != nil:
		return segment{}, fmt.Errorf("table: decode segment %q: %w", name, err)
	case seg.ID != strings.TrimSuffix(name, ".bin") || seg.SchemaHash != t.hash:
		return segment{}, fmt.Errorf("table: invalid segment %q: %w", name, ErrInvalidSegment)
	}
	if !segments.Valid(seg, t.fields, t.maxValueBytes()) {
		return segment{}, fmt.Errorf("table: validate segment %q: %w", name, ErrInvalidSegment)
	}
	return seg, nil
}

func (t *Table) prepare(items []queued, size int64) (*batch, error) {
	newID := identity.New
	if t.store.newSegmentID != nil {
		newID = t.store.newSegmentID
	}
	id, err := newID()
	if err != nil {
		return nil, err
	}
	seg := segmentOf[queued]{ID: id, SchemaHash: t.hash, Mutations: items}
	var data []byte
	if encode := t.store.encodeSegment; encode != nil {
		data, err = encode(seg)
	} else {
		data, err = seg.Encode(size)
	}
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) > t.batchLimit():
		return nil, ErrTooLarge
	}
	return &batch{key: path.Join(t.key("segments"), id+".bin"), data: data, items: items, size: size}, nil
}

// Publish the new batches together. On failure, the original queue stays
// intact for retry and no prefix is uploaded twice.
func (t *Table) prepareBatches() error {
	batches := t.batches
	limit := t.batchLimit()
	maxItems := len(t.queue)
	for items := t.queue; len(items) > 0; {
		end, size := segments.Prefix(min(len(items), maxItems), limit, func(i int) int64 { return items[i].size })
		b, err := t.prepare(items[:end:end], size)
		if err != nil {
			// A segment can exceed the estimate. Retry with smaller groups.
			if end > 1 && errors.Is(err, ErrTooLarge) {
				maxItems = end / 2
				continue
			}
			clear(t.batches[len(t.batches):cap(t.batches)])
			return err
		}
		b.index = len(batches)
		batches = append(batches, b)
		items = items[end:]
	}
	t.batches = batches
	t.queue = nil
	t.queueBytes = 0
	return nil
}

func (t *Table) batchLimit() int64 {
	return min(t.store.options.MaxBatchBytes, t.store.options.MaxObjectBytes)
}
