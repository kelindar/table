package table

import (
	"context"
	"iter"
	"slices"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
)

// Each scans a consistent local view in unspecified order. Callbacks run
// without table locks. Use Clone to keep a row beyond the range body.
// Cancellation or load failure yields one zero Row and the error.
func (t *Table) Each(ctx context.Context) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		s, err := t.scan(ctx, 0)
		if err != nil {
			yield(Row{}, err)
			return
		}
		s.each(ctx, yield)
	}
}

func (s *scan) each(ctx context.Context, yield func(Row, error) bool) {
	row := s.table.row("", nil)
	for s.advance(&row) {
		if ctx.Err() != nil {
			break
		}
		if !yield(row, nil) {
			return
		}
	}
	if err := ctx.Err(); err != nil {
		yield(Row{}, err)
	}
}

// A full SQL scan advances the reader in place. The pooled cursor keeps
// its callbacks between queries, but releases all snapshot references.
type directCursor struct {
	scan
	reader  *RowReader
	next    func() bool
	release func()
}

func (t *Table) directCursor(q *column.Seek, reader *RowReader) (func(), error) {
	s, err := t.scan(q.Context, q.Limit)
	if err != nil {
		return nil, err
	}
	c, ok := q.Scratch.(*directCursor)
	if !ok {
		c = new(directCursor)
		c.next = func() bool { return c.advance(c.reader.nextRow()) }
		c.release = func() { c.scan, c.reader = scan{}, nil }
		q.Scratch = c
	}
	c.scan, c.reader = s, reader
	c.reader.Reset(t.row("", nil))
	q.NextDirect = c.next
	if q.Limit == 0 && len(s.filters) == 0 {
		q.Cache = s.scanCache
		if name := q.AggregateText; name != "" && reader.row.schema[name].Kind == schema.Text {
			return c.textCursor(q, name), nil
		}
	}
	return c.release, nil
}

type scanText struct {
	name, value string
	valid       bool
	col         *column.Values
	i           uint32
	building    bool
}

const textSlotBytes = (8 << 20) + 4_000_000 // Payload and uint32 offsets.

// Only build on a repeated scan of the same field. Reserve at most two
// slots per snapshot. A nil entry means busy or over budget, so competing
// scans never wait for a build.
func (c *directCursor) textCursor(q *column.Seek, name string) func() {
	cache := c.scanCache
	if cache.Rows < 512 || cache.Rows > textSlotBytes/4 || !cache.Mu.TryLock() {
		return c.release
	}
	defer cache.Mu.Unlock()
	if cache.Text == nil {
		cache.Text = make(map[string]*column.Values)
	}
	col, seen := cache.Text[name]
	if !seen && len(cache.Text) < 2 {
		cache.Text[name] = new(column.Values)
	}
	if col == nil {
		return c.release
	}
	t := scanText{name: name, col: col, building: col.Ends == nil}
	if t.building {
		cache.Text[name] = nil
		col.Ends = make([]uint32, 0, cache.Rows)
		col.Data = make([]byte, 0, textCapacity(cache))
	}
	q.NextDirect = func() bool {
		if !c.next() {
			return false
		}
		t.read(c.reader)
		return true
	}
	return func() {
		t.publish(cache)
		q.NextDirect = nil
		c.reader.text = nil
		c.release()
	}
}

// Charge offsets before payload. Borrow spare capacity only after
// the other column has been sealed, so concurrent builders stay bounded.
func textCapacity(cache *column.ScanCache) int {
	budget := min(8<<20, textSlotBytes-4*cache.Rows)
	for _, other := range cache.Text {
		if other != nil && other.Ends != nil {
			budget = 2*budget - cap(other.Data)
		}
	}
	return min(32*cache.Rows, budget)
}

// Validate the complete column before taking the publication lock.
func (t *scanText) publish(cache *column.ScanCache) {
	if !t.building || t.col == nil {
		return
	}
	complete := int(t.i) == cache.Rows && t.col.Seal(cache.Rows, 0)
	if complete && len(t.col.Data) < cap(t.col.Data)/2 {
		t.col.Data = slices.Clone(t.col.Data)
	}
	cache.Mu.Lock()
	defer cache.Mu.Unlock()
	if complete {
		cache.Text[t.name] = t.col
	} else {
		cache.Text[t.name] = new(column.Values)
	}
}

// Borrow the cached value, or copy it once from the row before advancing.
func (t *scanText) read(r *RowReader) {
	col := t.col
	switch {
	case col == nil:
		return
	case !t.building:
		v, ok := col.At(t.i)
		t.value, t.valid = codec.Borrow(v), ok
	default:
		r.text = nil
		t.value, t.valid = r.BorrowText(t.name)
		start := len(col.Data)
		if start+len(t.value) > cap(col.Data) {
			t.col = nil
			return
		}
		if t.valid {
			col.Append(t.i, 0, []byte(t.value))
			t.value = codec.Borrow(col.Data[start:])
		}
	}
	r.text = t
	t.i++
}
