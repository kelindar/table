package table

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/upload"
)

// Version identifies an immutable snapshot within one table. Zero is invalid.
type Version uint64

const (
	objectRoot     = 8
	objectVersions = 9
)

// checkpoint.bin is the single publication point for both compaction and
// retention. Last survives removal of the final entry and prevents ABA.
type tableRoot struct {
	Head  checkpoint.Pointer
	Last  Version
	Index checkpoint.Pointer
}

func (root tableRoot) validIndex() bool {
	return root.Last != 0 && (root.Index == (checkpoint.Pointer{}) || root.Index.Parts > 0 && identity.Valid(root.Index.ID))
}

type snapshot struct {
	Head     checkpoint.Pointer
	Segments []string
}

type versions map[Version]snapshot

func (t *Table) publishRoot(ctx context.Context, etag string, root tableRoot) (bool, error) {
	var data []byte
	var err error
	switch {
	case root.Last != 0:
		data, err = codec.Pack(objectRoot, root)
	case root.Head.Parts != 0:
		data, err = codec.Pack(checkpoint.ShardedPointerTag, root.Head)
	default:
		data, err = codec.Pack(objectCheckpointPointer, root.Head.ID)
	}
	if err != nil {
		return false, err
	}
	var ok bool
	if etag == "" {
		_, ok, err = t.store.storage.Create(ctx, t.key("checkpoint.bin"), data)
	} else {
		_, ok, err = t.store.storage.Replace(ctx, t.key("checkpoint.bin"), etag, data)
	}
	return ok, err
}

func (t *Table) readVersions(ctx context.Context, root tableRoot) (versions, error) {
	if root.Index.ID == "" {
		return nil, nil
	}
	data, err := t.readParts(ctx, root.Index)
	if err != nil {
		return nil, err
	}
	var pins versions
	if err := codec.Unpack(objectVersions, data, &pins); err != nil {
		return nil, err
	}
	for v, p := range pins {
		if v == 0 || v > root.Last || p.Head != (checkpoint.Pointer{}) && !identity.Valid(p.Head.ID) {
			return nil, ErrInvalidSegment
		}
		for _, name := range p.Segments {
			if !identity.Valid(name) || !strings.HasSuffix(name, ".bin") {
				return nil, ErrInvalidSegment
			}
		}
	}
	return pins, nil
}

// Pin flushes this table's pending writes and retains the durable snapshot
// until Unpin. Concurrent uploads may be included. IDs start at one.
func (t *Table) Pin(ctx context.Context) (Version, error) {
	switch {
	case t.historical:
		return 0, ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return 0, ErrClosed
	}
	if err := flushTables(ctx, []*Table{t}); err != nil {
		return 0, err
	}
	var v Version
	err := t.run(ctx, func(ctx context.Context) error {
		var err error
		v, err = t.changeVersion(ctx, 0)
		return err
	})
	return v, err
}

// Unpin releases v for garbage collection. Already opened views stay usable.
func (t *Table) Unpin(ctx context.Context, v Version) error {
	switch {
	case t.historical:
		return ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return ErrClosed
	case v == 0:
		return ErrNotFound
	}
	return t.run(ctx, func(ctx context.Context) error {
		_, err := t.changeVersion(ctx, v)
		return err
	})
}

// Each attempt lists segments after reading the root. If a checkpoint
// advances and prunes any of them, our conditional write must fail.
func (t *Table) changeVersion(ctx context.Context, remove Version) (Version, error) {
	for attempt := 0; attempt < 16; attempt++ {
		if t.store.state.Load() != storeOpen {
			return 0, ErrClosed
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return 0, err
		}
		t.versioned = root.Last != 0 || remove == 0
		err = t.updateIndex(ctx, &root, remove)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return 0, err
		}
		ok, err := t.publishRoot(ctx, etag, root)
		switch {
		case err != nil:
			return 0, err
		case ok:
			return root.Last, nil
		case !upload.Wait(ctx, upload.Delay(attempt)):
			return 0, ctx.Err()
		}
	}
	return 0, errCheckpointConflict
}

func (t *Table) updateIndex(ctx context.Context, root *tableRoot, remove Version) error {
	pins, err := t.readVersions(ctx, *root)
	if err != nil {
		return err
	}
	switch {
	case remove != 0:
		if _, ok := pins[remove]; !ok {
			return ErrNotFound
		}
		delete(pins, remove)
	case root.Last == math.MaxUint64:
		return ErrTooLarge
	default:
		names, err := t.uncovered(ctx, root.Head)
		if err != nil {
			return err
		}
		if pins == nil {
			pins = make(versions)
		}
		root.Last++
		pins[root.Last] = snapshot{root.Head, names}
	}
	root.Index = checkpoint.Pointer{}
	if len(pins) > 0 {
		root.Index, err = t.writeParts(ctx, objectVersions, pins)
	}
	return err
}

// Only the coverage prefix of an inline checkpoint is needed. Never
// decode its rows or read a shard to pin a version.
func (t *Table) uncovered(ctx context.Context, head checkpoint.Pointer) ([]string, error) {
	names, err := t.segmentNames(ctx)
	if err != nil || head.ID == "" || len(names) == 0 {
		return names, err
	}
	coverage, err := t.coverage(ctx, head)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(names, func(name string) bool {
		_, covered := slices.BinarySearch(coverage, name)
		return covered
	}), nil
}

func (t *Table) coverage(ctx context.Context, head checkpoint.Pointer) ([]string, error) {
	if head.Parts != 0 {
		m, err := t.readManifest(ctx, head, keepFrames)
		return m.Meta.Coverage, err
	}
	data, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.ID+".bin"))
	if err != nil {
		return nil, err
	}
	var header struct {
		SchemaHash uint64
		Coverage   []string
	}
	if err := codec.Unpack(objectCheckpoint, data, &header); err != nil {
		return nil, err
	}
	slices.Sort(header.Coverage)
	return header.Coverage, nil
}

// Version loads v as a read-only table. A missing or released version
// returns ErrNotFound. No WAL, polling or upload workers attach to the view.
func (t *Table) Version(ctx context.Context, v Version) (*Table, error) {
	for {
		if t.store.state.Load() != storeOpen {
			return nil, ErrClosed
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return nil, err
		}
		view, err := t.openVersion(ctx, root, v)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		if !retry {
			return view, err
		}
	}
}

func (t *Table) openVersion(ctx context.Context, root tableRoot, v Version) (*Table, error) {
	pins, err := t.readVersions(ctx, root)
	if err != nil {
		return nil, err
	}
	p, ok := pins[v]
	if !ok {
		return nil, ErrNotFound
	}
	view := t.emptyView()
	view.historical = true
	if err := view.refreshCheckpoint(ctx, p.Head); err != nil {
		return nil, err
	}
	for _, name := range p.Segments {
		seg, err := view.readSegment(ctx, name)
		if err != nil {
			return nil, err
		}
		if err := view.mergeSegment(name, seg); err != nil {
			return nil, err
		}
	}
	return view, nil
}
