package table

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"

	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/store"
)

// Public pull iterators cannot report a storage error after opening. Capture
// their rows before returning, spilling large views to a private mapping.
// Ranked scans sort each batch and merge the runs as the caller advances.
type snapshotBuffer struct {
	data, scratch []byte
	binary        []byte // Reused while reconstructing the next column row.
	offsets       []int
	sizes         []int
	spill         *os.File
	batch         int64
}

type rowScore func(Row) (float64, bool, error)

func (t *Table) capturePages(ctx context.Context, limit int, score rowScore) (*pageIterator, error) {
	return scanPages(ctx, t, nil, func(p *pageScan) (*pageIterator, error) {
		return p.capture(limit, score)
	})
}

func (p *pageScan) capture(limit int, score rowScore) (_ *pageIterator, err error) {
	t := p.table
	b := snapshotBuffer{batch: min(4<<20, max(64<<10, t.store.options.MaxMemory/8))}
	defer func() {
		if b.spill != nil {
			err = cmp.Or(err, b.spill.Close())
		}
	}()
	for r, err := range p.rows {
		if err != nil {
			return nil, err
		}
		if err := b.add(r, score); err != nil {
			return nil, err
		}
		limit--
		if limit == 0 {
			break
		}
		if int64(len(b.data)+8*len(b.offsets)) >= b.batch {
			if err := b.flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	return b.open(t.row("", nil))
}

// Each frame starts with the distance, ID length and payload length.
const frameHeader = 16

func (b *snapshotBuffer) add(r Row, score rowScore) error {
	var distance float64
	if score != nil {
		d, ok, err := score(r)
		if err != nil || !ok {
			return err
		}
		distance = d
		b.offsets = append(b.offsets, len(b.data))
	}
	payload := r.payload
	if ref := r.ref(); ref != nil {
		raw := row.Payload{Data: b.binary[:0]}
		if err := raw.LoadRecord(recordState{Base: ref}, r.schema); err != nil {
			return err
		}
		payload = raw.Freeze(row.CacheRows)
		// Do not retain a single decompressed value larger than the batch.
		if int64(cap(raw.Data)) <= b.batch {
			b.binary = raw.Data
		}
	}
	b.data = binary.LittleEndian.AppendUint64(b.data, math.Float64bits(distance))
	b.data = binary.LittleEndian.AppendUint32(b.data, uint32(len(r.ID())))
	b.data = binary.LittleEndian.AppendUint32(b.data, uint32(len(payload)))
	b.data = append(b.data, r.ID()...)
	b.data = append(b.data, payload...)
	return nil
}

type snapshotRun []byte

func (r snapshotRun) distance() float64 {
	return math.Float64frombits(binary.LittleEndian.Uint64(r))
}

func (r snapshotRun) id() []byte {
	return r[frameHeader : frameHeader+int(binary.LittleEndian.Uint32(r[8:]))]
}

func (r snapshotRun) size() int {
	return frameHeader + len(r.id()) + int(binary.LittleEndian.Uint32(r[12:]))
}

func compareRuns(a, b snapshotRun) int {
	if d := cmp.Compare(a.distance(), b.distance()); d != 0 {
		return d
	}
	return bytes.Compare(a.id(), b.id())
}

func (b *snapshotBuffer) sorted() []byte {
	if len(b.offsets) == 0 {
		return b.data
	}
	slices.SortFunc(b.offsets, func(i, j int) int {
		return compareRuns(b.data[i:], b.data[j:])
	})
	out := slices.Grow(b.scratch[:0], len(b.data))
	for _, start := range b.offsets {
		r := snapshotRun(b.data[start:])
		out = append(out, r[:r.size()]...)
	}
	b.scratch = out
	return out
}

func (b *snapshotBuffer) flush() error {
	if len(b.data) == 0 {
		return nil
	}
	if b.spill == nil {
		var err error
		if b.spill, err = store.NewSpill(); err != nil {
			return fmt.Errorf("table: create spill: %w", err)
		}
	}
	n, err := b.spill.Write(b.sorted())
	if err != nil {
		return err
	}
	if len(b.offsets) != 0 {
		b.sizes = append(b.sizes, n)
	}
	b.data, b.offsets = b.data[:0], b.offsets[:0]
	return nil
}

func (b *snapshotBuffer) open(template Row) (*pageIterator, error) {
	c := &pageIterator{template: template}
	if b.spill == nil {
		if len(b.data) > 0 {
			c.runs = []snapshotRun{b.sorted()}
		}
		return c, nil
	}
	if err := b.flush(); err != nil {
		return nil, err
	}
	mapping, err := store.MapSpill(b.spill)
	if err != nil {
		return nil, err
	}
	b.spill = nil
	c.mapping = mapping
	data := mapping.Data
	// Snapshot has no close method. Release abandoned iterators too.
	c.cleanup = runtime.AddCleanup(c, (*store.Mapping).Close, c.mapping)
	// Unranked batches form a single sequential run.
	if len(b.sizes) == 0 {
		b.sizes = []int{len(data)}
	}
	c.runs = make([]snapshotRun, len(b.sizes))
	for i, n := range b.sizes {
		c.runs[i] = data[:n]
		data = data[n:]
	}
	heap.Init(c.runs, c.less)
	return c, nil
}

type pageIterator struct {
	template Row
	runs     []snapshotRun
	mapping  *store.Mapping
	cleanup  runtime.Cleanup
}

func (c *pageIterator) less(i, j int) bool {
	return compareRuns(c.runs[i], c.runs[j]) < 0
}

func (c *pageIterator) close() {
	if c.mapping != nil {
		c.cleanup.Stop()
		c.mapping.Close()
	}
	*c = pageIterator{}
}

func (c *pageIterator) next() (Row, bool) {
	if len(c.runs) == 0 {
		return Row{}, false
	}
	first := c.runs[0]
	id, n := first.id(), first.size()
	out := c.template
	out.base.ID = string(id)
	out.payload = slices.Clone(first[frameHeader+len(id) : n])
	c.runs[0] = first[n:]
	if len(c.runs[0]) == 0 {
		last := len(c.runs) - 1
		c.runs[0] = c.runs[last]
		c.runs = c.runs[:last]
	}
	if len(c.runs) == 0 {
		c.close()
	} else if len(c.runs) > 1 {
		heap.Down(c.runs, 0, c.less)
	}
	runtime.KeepAlive(c)
	return out, true
}

func (t *Table) pageVectors(ctx context.Context, field string, d definition, q simd.Cosine, yield func(Match, error) bool) {
	var buf row.Buffer
	c, err := t.capturePages(ctx, 0, func(r Row) (float64, bool, error) {
		_, data, err := r.lookup(field, d, &buf)
		if err != nil || len(data) == 0 {
			return 0, false, err
		}
		distance, ok := q.DistancePacked(d.Kind.VectorWidth().Packed(data, d.Dims))
		return distance, ok, nil
	})
	if err != nil {
		yield(Match{}, err)
		return
	}
	c.each(ctx, yield)
}

func (c *pageIterator) each(ctx context.Context, yield func(Match, error) bool) {
	defer c.close()
	for len(c.runs) > 0 {
		if err := ctx.Err(); err != nil {
			yield(Match{}, err)
			return
		}
		distance := c.runs[0].distance()
		r, _ := c.next()
		if !yield(Match{Row: r, Distance: distance}, nil) {
			return
		}
	}
}
