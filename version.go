package table

import (
	"context"
	"maps"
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
	objectVersions = 9 // Original index with a full segment list per pin.
	objectHistory  = 10
	objectLiveRoot = 11
	objectCoverage = 12
)

// checkpoint.bin is the single publication point for both compaction and
// retention. Last survives removal of the final entry and prevents ABA.
type tableRoot struct {
	Head     checkpoint.Pointer
	Last     Version
	Index    checkpoint.Pointer
	Coverage checkpoint.Pointer // Live-only, never retained by a pin.
}

func (root tableRoot) validIndex() bool {
	return root.Last != 0 && validParts(root.Index) && validParts(root.Coverage) && (root.Coverage.ID == "" || root.Head.ID != "")
}

func validParts(p checkpoint.Pointer) bool {
	return p == (checkpoint.Pointer{}) || p.Parts > 0 && identity.Valid(p.ID)
}

type snapshot struct {
	Head     checkpoint.Pointer
	Segments []string
}

// While the checkpoint stays unchanged, uncovered segments can only
// accumulate. A pin therefore needs just an end offset into one shared
// list. Unpinning the last pin in a group releases its exclusive suffix.
type generation struct {
	Head     checkpoint.Pointer
	Segments []string
	Pins     []boundary
}

type boundary struct {
	Number Version
	End    int
}

type versions []generation

func (pins versions) add(v Version, head checkpoint.Pointer, names []string) versions {
	last := len(pins) - 1
	if last < 0 || pins[last].Head != head || !pins[last].extend(names) {
		pins = append(pins, generation{Head: head, Segments: names})
	}
	g := &pins[len(pins)-1]
	g.Pins = append(g.Pins, boundary{v, len(g.Segments)})
	return pins
}

// Listings are sorted by random segment ID, not by publication time.
// A non-superset needs its own group to preserve the exact listing.
func (g *generation) extend(names []string) bool {
	if len(names) < len(g.Segments) {
		return false
	}
	seen := make(map[string]bool, len(g.Segments))
	for _, name := range g.Segments {
		seen[name] = true
	}
	combined := g.Segments
	for _, name := range names {
		if !seen[name] {
			combined = append(combined, name)
		}
	}
	if len(combined) != len(names) {
		return false
	}
	g.Segments = combined
	return true
}

func (pins versions) find(v Version) (int, int) {
	for i, g := range pins {
		for j, p := range g.Pins {
			if p.Number == v {
				return i, j
			}
		}
	}
	return -1, -1
}

func (pins versions) remove(v Version) (versions, error) {
	i, j := pins.find(v)
	if i < 0 {
		return nil, ErrNotFound
	}
	g := &pins[i]
	if len(g.Pins) == 1 {
		return slices.Delete(pins, i, i+1), nil
	}
	g.Pins = slices.Delete(g.Pins, j, j+1)
	g.Segments = g.Segments[:g.Pins[len(g.Pins)-1].End]
	return pins, nil
}

func (t *Table) publishRoot(ctx context.Context, etag string, root tableRoot) (bool, error) {
	var data []byte
	var err error
	switch {
	case root.Last != 0:
		data, err = codec.Pack(objectLiveRoot, root)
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
	if codec.Validate(objectVersions, data) == nil {
		var old map[Version]snapshot
		if err := codec.Unpack(objectVersions, data, &old); err != nil {
			return nil, err
		}
		for _, v := range slices.Sorted(maps.Keys(old)) {
			p := old[v]
			pins = pins.add(v, p.Head, p.Segments)
		}
	} else if err := codec.Unpack(objectHistory, data, &pins); err != nil {
		return nil, err
	}
	if !pins.valid(root.Last) {
		return nil, ErrInvalidSegment
	}
	return pins, nil
}

func (pins versions) valid(last Version) bool {
	var prev Version
	for _, g := range pins {
		if !g.valid(prev) {
			return false
		}
		prev = g.Pins[len(g.Pins)-1].Number
	}
	return prev != 0 && prev <= last
}

func (g generation) valid(prev Version) bool {
	if g.Head != (checkpoint.Pointer{}) && !identity.Valid(g.Head.ID) {
		return false
	}
	for _, name := range g.Segments {
		if !identity.Valid(name) || !strings.HasSuffix(name, ".bin") {
			return false
		}
	}
	end := 0
	for _, p := range g.Pins {
		if p.Number <= prev || p.End < end {
			return false
		}
		prev, end = p.Number, p.End
	}
	return len(g.Pins) > 0 && end == len(g.Segments)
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
		if err == nil {
			t.compactAt = 0
		}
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
		previous := root.Index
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
			t.discardIndex(ctx, previous)
			return root.Last, nil
		}
		t.discardIndex(ctx, root.Index)
		if !upload.Wait(ctx, upload.Delay(attempt)) {
			return 0, ctx.Err()
		}
	}
	return 0, errCheckpointConflict
}

// After a definitive CAS result, one index can never become reachable
// again. A reader racing deletion retries from the new root. Ambiguous
// writes and interrupted cleanup are left for checkpoint collection.
func (t *Table) discardIndex(ctx context.Context, head checkpoint.Pointer) {
	for i := range head.Parts {
		if err := t.store.storage.Delete(ctx, t.key("checkpoints/"+head.Part(i))); err != nil {
			return
		}
	}
}

func (t *Table) updateIndex(ctx context.Context, root *tableRoot, remove Version) error {
	pins, err := t.readVersions(ctx, *root)
	if err != nil {
		return err
	}
	switch {
	case remove != 0:
		pins, err = pins.remove(remove)
		if err != nil {
			return err
		}
	case root.Last == math.MaxUint64:
		return ErrTooLarge
	default:
		names, err := t.uncovered(ctx, *root)
		if err != nil {
			return err
		}
		root.Last++
		pins = pins.add(root.Last, root.Head, names)
	}
	root.Index = checkpoint.Pointer{}
	if len(pins) > 0 {
		root.Index, err = t.writeParts(ctx, objectHistory, pins)
	}
	return err
}

// Only the coverage prefix of an inline checkpoint is needed. Never
// decode its rows or read a shard to pin a version.
func (t *Table) uncovered(ctx context.Context, root tableRoot) ([]string, error) {
	names, err := t.segmentNames(ctx)
	if err != nil || root.Head.ID == "" || len(names) == 0 {
		return names, err
	}
	coverage, err := t.coverage(ctx, root)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(names, func(name string) bool {
		_, covered := slices.BinarySearch(coverage, name)
		return covered
	}), nil
}

func (t *Table) coverage(ctx context.Context, root tableRoot) ([]string, error) {
	if root.Coverage.ID != "" {
		data, err := t.readParts(ctx, root.Coverage)
		if err != nil {
			return nil, err
		}
		var names []string
		if err := codec.Unpack(objectCoverage, data, &names); err != nil {
			return nil, err
		}
		return names, validateCoverage(names)
	}
	head := root.Head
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
	return header.Coverage, validateCoverage(header.Coverage)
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
	i, j := pins.find(v)
	if i < 0 {
		return nil, ErrNotFound
	}
	p := pins[i]
	names := p.Segments[:p.Pins[j].End]
	slices.Sort(names)
	view := t.emptyView()
	view.historical = true
	if err := view.refreshCheckpoint(ctx, tableRoot{Head: p.Head}); err != nil {
		return nil, err
	}
	for _, name := range names {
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
