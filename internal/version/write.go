package version

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
)

// ErrNotFound reports a request to release a missing pin.
var ErrNotFound = errors.New("table: record not found")

// Snapshot caches a sorted segment list for one immutable object.
type Snapshot struct {
	Head     checkpoint.Pointer
	Segments []string
}

// Change tracks one conditional root publication. Pin can seal one page
// and add a chunk. Unpin can replace or empty one page.
type Change struct {
	Parts  checkpoint.Parts
	Prefix *Snapshot

	previous, index      checkpoint.Pointer
	before, after, chunk checkpoint.Pointer
}

// Commit drops the superseded index and page after successful publication.
func (change *Change) Commit(ctx context.Context) {
	change.Parts.Discard(ctx, change.previous)
	change.Parts.Discard(ctx, change.before)
}

// Discard drops the new objects only on a definite failure. An ambiguous
// publication must leave them for the next sweep.
func (change *Change) Discard(ctx context.Context) {
	change.Parts.Discard(ctx, change.index)
	change.Parts.Discard(ctx, change.after)
	change.Parts.Discard(ctx, change.chunk)
}

// Update prepares a new index for a single publication attempt. A zero
// remove pins the current listing. The listing is consumed in place.
// Update discards partial writes on failure.
// Use a fresh Change and a copy of the published root for each attempt.
func (root *Root[V]) Update(ctx context.Context, change *Change, remove V, uncovered func(context.Context, Root[V]) ([]string, error), active func() bool) error {
	change.previous = root.Index
	c, err := root.ReadCatalog(ctx, change.Parts)
	if err != nil {
		return err
	}
	switch {
	case remove != 0:
		err = change.releasePin(ctx, &c, uint64(remove))
		root.Released++
	case root.Last == math.MaxUint64:
		return store.ErrTooLarge
	default:
		err = root.appendPin(ctx, &c, change, uncovered, active)
	}
	if err == nil && len(c.Pages)+len(c.Tail) > 0 {
		change.index, err = change.Parts.Write(ctx, HistoryTag, c)
	}
	if err != nil {
		change.Discard(ctx)
		return err
	}
	root.Index = change.index
	return nil
}

func (root *Root[V]) appendPin(ctx context.Context, c *Catalog, change *Change, uncovered func(context.Context, Root[V]) ([]string, error), active func() bool) error {
	names, err := uncovered(ctx, *root)
	if err != nil {
		return err
	}
	last := c.Latest(root.Head)
	seal := c.Full()
	if seal {
		change.after, err = change.Parts.Write(ctx, PageTag, c.Tail)
		if err != nil {
			return err
		}
		c.Seal(uint64(root.Last), change.after)
	}
	prefix := last.Prefix
	// Freeze long prefixes once. Subsequent pages store only deltas.
	if seal && len(last.Segments) > PageSize/8 {
		change.chunk, err = change.Parts.Write(ctx, ChunkTag, Chunk{Previous: last.Prefix, Segments: last.Segments})
		if err != nil {
			return err
		}
		prefix = change.chunk
	}
	if prefix.ID != "" {
		names, err = change.withoutPrefix(ctx, last, prefix, names, active)
		if err != nil {
			return err
		}
	}
	root.Last++
	c.Tail = c.Tail.Add(uint64(root.Last), root.Head, prefix, names)
	return nil
}

// IdlePrefixLimit bounds metadata retained when Pin runs without resident rows.
const IdlePrefixLimit = 4096

// A checkpoint cannot lose an uncovered segment without advancing the
// root. Refuse to publish a snapshot missing part of its common prefix.
func (change *Change) withoutPrefix(ctx context.Context, last Generation, p checkpoint.Pointer, names []string, active func() bool) ([]string, error) {
	covered, err := change.prefixSegments(ctx, last, p, active)
	if err != nil {
		return nil, err
	}
	rest := checkpoint.ExcludeNames(names, covered)
	if len(names)-len(rest) != len(covered) {
		return nil, fmt.Errorf("table: missing segment from version prefix: %w", fs.ErrNotExist)
	}
	return rest, nil
}

func (change *Change) prefixSegments(ctx context.Context, last Generation, p checkpoint.Pointer, active func() bool) ([]string, error) {
	if change.Prefix.Head == p {
		return change.Prefix.Segments, nil
	}
	// A local seal already has the delta. Only a foreign prefix needs I/O.
	segments := change.Prefix.Segments
	if change.Prefix.Head != last.Prefix {
		var err error
		segments, err = ReadPrefix(ctx, change.Parts, last.Prefix, nil)
		if err != nil {
			return nil, err
		}
	}
	if p != last.Prefix {
		segments = append(segments, last.Segments...)
	}
	slices.Sort(segments)

	if len(segments) <= IdlePrefixLimit || active() {
		*change.Prefix = Snapshot{p, segments}
	} else {
		*change.Prefix = Snapshot{}
	}
	return segments, nil
}

func (change *Change) releasePin(ctx context.Context, c *Catalog, v uint64) error {
	i := c.Locate(v)
	pins, err := c.ReadPage(ctx, change.Parts, i)
	if err != nil {
		return err
	}
	pins, ok := pins.Remove(v)
	if !ok {
		return ErrNotFound
	}
	var rewrite bool
	change.before, rewrite = c.Release(i, pins)
	if !rewrite {
		return nil
	}
	change.after, err = change.Parts.Write(ctx, PageTag, pins)
	c.Pages[i].Data = change.after
	return err
}
