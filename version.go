package table

import (
	"context"
	"slices"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
)

// Version identifies an immutable snapshot within one table. Zero is invalid.
type Version uint64

const (
	objectRoot     = 8
	objectVersions = version.LegacyTag // Original index with a full segment list per pin.
	objectHistory  = version.HistoryTag
	objectLiveRoot = 11
	objectCoverage = 12
	objectPage     = version.PageTag
)

// checkpoint.bin is the single publication point for both compaction and
// retention. Last survives removal of the final entry and prevents ABA.
type tableRoot struct {
	Head     checkpoint.Pointer
	Last     Version
	Index    checkpoint.Pointer
	Coverage checkpoint.Pointer // Live-only, never retained by a pin.
	Released Version            // Count of successful releases, including those between polls.
	Swept    Version            // Last release covered by a completed cleanup.
}

func (root tableRoot) validIndex() bool {
	return root.Last != 0 && root.Swept <= root.Released && root.Released <= root.Last && version.ValidParts(root.Index) && version.ValidParts(root.Coverage) && (root.Coverage.ID == "" || root.Head.ID != "")
}

func (root tableRoot) pendingRelease() Version {
	if root.Swept == root.Released {
		return 0
	}
	return root.Released
}

type snapshot struct {
	Head     checkpoint.Pointer
	Segments []string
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
	for attempt := 0; ; attempt++ {
		if err := publicationAttempt(ctx, attempt); err != nil {
			return 0, err
		}
		if t.store.state.Load() != storeOpen {
			return 0, ErrClosed
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return 0, err
		}
		t.observeHistory(root.Last != 0, root.pendingRelease())
		previous := root.Index
		var change pageChange
		err = t.updateIndex(ctx, &root, remove, &change)
		if err != nil {
			t.discardProposal(ctx, change)
		}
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
			t.sweepAt = time.Time{} // Publication may have left an unreachable proposal.
			return 0, err
		case ok:
			t.observeHistory(true, root.pendingRelease())
			t.discardParts(ctx, previous)
			t.discardParts(ctx, change.before)
			return root.Last, nil
		}
		t.discardParts(ctx, root.Index)
		t.discardProposal(ctx, change)
	}
}

// Only the coverage prefix of an inline checkpoint is needed. Never
// decode its rows or read a shard to pin a version.
func (t *Table) uncovered(ctx context.Context, root tableRoot) ([]string, error) {
	names, err := t.segmentNames(ctx)
	if err != nil || root.Head.ID == "" || len(names) == 0 {
		return names, err
	}
	// Only reuse standalone coverage. An inline checkpoint or manifest
	// is part of the snapshot, so its read must still detect damage.
	covered := t.covered.Segments
	if root.Coverage.ID == "" || t.covered.Head != root.Coverage {
		covered, err = t.coverage(ctx, root)
		if err != nil {
			return nil, err
		}
		if root.Coverage.ID != "" && t.isActive() {
			t.covered = snapshot{root.Coverage, covered}
		}
	}
	return excludeNames(names, covered), nil
}

func excludeNames(names, covered []string) []string {
	return slices.DeleteFunc(names, func(name string) bool {
		for len(covered) > 0 && covered[0] < name {
			covered = covered[1:]
		}
		return len(covered) > 0 && covered[0] == name
	})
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
		return names, checkpoint.ValidateCoverage(names)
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
	return header.Coverage, checkpoint.ValidateCoverage(header.Coverage)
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
	c, err := t.readCatalog(ctx, root)
	if err != nil {
		return nil, err
	}
	pins, err := t.readPage(ctx, c, c.Locate(uint64(v)))
	if err != nil {
		return nil, err
	}
	i, j := pins.Find(uint64(v))
	if i < 0 {
		return nil, ErrNotFound
	}
	p := pins[i]
	names, err := t.readPrefix(ctx, p.Prefix, nil)
	if err != nil {
		return nil, err
	}
	names = append(names, p.Segments[:p.Pins[j].End]...)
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
