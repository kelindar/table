package table

import (
	"context"
	"iter"
	"math"
	"slices"

	"github.com/kelindar/floats"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/order"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/search"
	"github.com/kelindar/table/internal/simd"
)

// Each scans a consistent local view in unspecified order. Callbacks run
// without table locks. Use Clone to keep a row beyond the range body.
// Paged scans may use temporary disk space before yielding the first row.
// Cancellation or load failure yields one zero Row and the error.
func (t *Table) Each(ctx context.Context) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		if t.pages != nil {
			t.eachPage(ctx, nil, yield)
			return
		}
		s, err := t.scan(ctx, 0)
		if err != nil {
			yield(Row{}, err)
			return
		}
		s.each(ctx, nil, yield)
	}
}

// Both resident views and loaded shards use the same mask and delta cursor.
func (s *scan) each(ctx context.Context, q *scalarQuery, yield func(Row, error) bool) bool {
	if q != nil && q.filters != nil {
		s.Filters = q.filters
	}
	r := s.table.row("", nil)
	for s.advance(&r) && ctx.Err() == nil {
		// Boolean masks already selected the matching column slots.
		if q != nil && (q.filters == nil || s.Page >= len(s.Pages)) {
			switch ok, err := q.accept(r); {
			case err != nil:
				yield(Row{}, err)
				return false
			case !ok:
				continue
			}
		}
		if !yield(r, nil) {
			return false
		}
	}
	if err := ctx.Err(); err != nil {
		yield(Row{}, err)
		return false
	}
	return true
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
	if q.Limit == 0 && len(s.Filters) == 0 {
		q.Cache = s.scanCache
		if name := q.AggregateText; name != "" {
			d := reader.row.schema[name]
			if d.Kind == schema.Text || d.Kind == schema.Dictionary {
				return c.textCursor(q, name, d.IDs), nil
			}
		}
	}
	return c.release, nil
}

type scanText struct {
	name, value string
	ids         map[string]int
	valid       bool
	col         *column.Text
	i           uint32
	building    bool
}

const textSlotBytes = (8 << 20) + 4_000_000 // Payload and uint32 offsets.

// Only build on a repeated scan of the same field. Reserve at most two
// slots per snapshot. A nil entry means busy or over budget, so competing
// scans never wait for a build.
func (c *directCursor) textCursor(q *column.Seek, name string, ids map[string]int) func() {
	cache := c.scanCache
	if cache.Rows < 512 || cache.Rows > textSlotBytes/4 || !cache.Mu.TryLock() {
		return c.release
	}
	defer cache.Mu.Unlock()
	if cache.Text == nil {
		cache.Text = make(map[string]*column.Text)
	}
	col, seen := cache.Text[name]
	if !seen && len(cache.Text) < 2 {
		cache.Text[name] = new(column.Text)
	}
	if col == nil {
		return c.release
	}
	t := scanText{name: name, ids: ids, col: col, building: col.Ends == nil}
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
		cache.Text[t.name] = new(column.Text)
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

// Match embeds the matching row. Distance is 1 minus cosine similarity
// for vectors (0 is closest, 2 is opposite), and zero for scalar matches.
type Match struct {
	Row
	Distance float64
}

// Find scans visible rows that contain field. Text uses case-sensitive substring
// matching, or a whole-string pattern when * or ? occurs. Other scalar fields match exactly, including
// BLOB bytes and normalized JSON. Scalar matches stream from a local snapshot.
//
// Vector queries take a nonzero, finite []float32 of the declared dimension.
// Find copies a vector before returning. WithEmbedder also accepts a string,
// embedded once per iteration before capturing the view. Find scans all rows, skips zero vectors,
// then yields by increasing cosine distance and row ID.
// Invalid fields and queries yield ErrInvalidValue. As with Each, use Clone to
// retain a row. Breaking the loop stops iteration.
func (t *Table) Find(ctx context.Context, field string, query any) iter.Seq2[Match, error] {
	d := t.fields[field]
	if text, ok := query.(string); ok && d.Dims > 0 {
		return func(yield func(Match, error) bool) {
			v, err := embedText(ctx, t.store.options.Embedder, text)
			if err != nil {
				yield(Match{}, err)
				return
			}
			t.Find(ctx, field, v)(yield)
		}
	}
	match, vector, ok := prepareFind(d, query)
	return func(yield func(Match, error) bool) {
		switch err := ctx.Err(); {
		case err != nil:
			yield(Match{}, err)
			return
		case !ok:
			yield(Match{}, invalidField(field))
			return
		}
		if t.pages != nil {
			if match == nil {
				t.pageVectors(ctx, field, d, vector, yield)
			} else {
				q := newScalarQuery(field, d, match)
				t.eachPage(ctx, &q, func(r Row, err error) bool { return yield(Match{Row: r}, err) })
			}
			return
		}
		s, err := t.scan(ctx, 0)
		if err == nil {
			if match != nil {
				q := newScalarQuery(field, d, match)
				s.each(ctx, &q, func(r Row, err error) bool { return yield(Match{Row: r}, err) })
				return
			}
			err = s.findVector(ctx, field, d, vector, yield)
		}
		if err != nil {
			yield(Match{}, err)
		}
	}
}

func (s *scan) findVector(ctx context.Context, field string, d definition, vector simd.Cosine, yield func(Match, error) bool) error {
	hits, err := s.vectorHits(ctx, field, d, vector)
	if err != nil {
		return err
	}
	for hit := range s.nearest(hits) {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref, payload := s.at(hit.Location)
		if !yield(Match{Row: s.table.recordRow(ref.ID, payload, &ref), Distance: 1 - float64(hit.Key)}, nil) {
			break
		}
	}
	return nil
}

type scalarQuery struct {
	field   string
	d       definition
	match   func(cell) bool
	buf     row.Buffer
	filters []column.Filter
}

// Lookups may unpack into the query's scratch buffer. Keep the yielded row independent.
func (q *scalarQuery) accept(r Row) (bool, error) {
	value, _, err := r.lookup(q.field, q.d, &q.buf)
	return value.Type != 0 && q.match(value), err
}

func newScalarQuery(field string, d definition, match func(cell) bool) scalarQuery {
	q := scalarQuery{field: field, d: d, match: match}
	if d.Kind == schema.Boolean {
		f := column.Filter{Name: field}
		if match(cell{Type: schema.Boolean, Integer: 1}) {
			f.Bit = 1
		}
		q.filters = []column.Filter{f}
	}
	return q
}

func (s *scan) vectorHits(ctx context.Context, field string, d definition, q simd.Cosine) ([]order.Entry[float32], error) {
	s.Vector = field
	count := len(s.Delta)
	for _, p := range s.Pages {
		if values := p.Block.Fields[field]; values != nil {
			count += min(p.Visible.Count(), values.Valid.Count())
		}
	}
	hits := make([]order.Entry[float32], 0, count)
	switch d.Kind.VectorWidth() {
	case 4:
		return s.scanVectors(ctx, hits, d, q, floats.NewQ4)
	case 8:
		return s.scanVectors(ctx, hits, d, q, floats.NewQ8)
	case 32:
		return s.scanVectors(ctx, hits, d, q, simd.FP32)
	default:
		return s.scanVectors(ctx, hits, d, q, floats.NewFP16)
	}
}

func (s *scan) scanVectors[V floats.Vector](ctx context.Context, hits []order.Entry[float32], d definition, q simd.Cosine, newRow func(int, ...[]byte) V) ([]order.Entry[float32], error) {
	const batchSize = 256
	query := q.Query(int(d.Kind.VectorWidth()))
	var rows [batchSize]V
	var scores [batchSize]float32
	var locations [batchSize]location
	n := 0
	flush := func() {
		floats.CosineBatch(scores[:n], rows[:n], query)
		hits = appendScores(hits, locations[:n], scores[:n])
		n = 0
	}
	var buf row.Buffer
	var src [1][]byte
	row := s.table.row("", nil)
	for s.advance(&row) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var packed []byte
		var loc location
		if s.Packed != nil {
			loc = location{Page: uint32(s.Page + 1), Slot: row.base.Slot}
			packed, _ = s.Packed.At(row.base.Slot)
		} else {
			loc.Slot = uint32(s.Pos - 1)
			var err error
			view := row
			_, packed, err = view.lookup(s.Vector, d, &buf)
			if err != nil {
				return nil, err
			}
		}
		if len(packed) == 0 {
			continue
		}
		src[0] = packed
		rows[n] = newRow(len(query), src[:]...)
		locations[n] = loc
		n++
		// Compressed delta data borrows buf until the next lookup. Column
		// blocks and uncompressed binary payloads are immutable.
		if n == batchSize || row.base.Block == nil && row.payload[0] != codec.BinaryRowTag {
			flush()
		}
	}
	flush()
	return hits, ctx.Err()
}

func appendScores(hits []order.Entry[float32], locations []location, scores []float32) []order.Entry[float32] {
	for i, score := range scores {
		if !math.IsNaN(float64(score)) {
			hits = append(hits, order.Entry[float32]{Key: score, Location: locations[i]})
		}
	}
	return hits
}

// Heapify in place. Only ties and yielded rows need to resolve their IDs.
func (v *snapshotRows) nearest(hits []order.Entry[float32]) iter.Seq[order.Entry[float32]] {
	return heap.Ordered(hits, func(i, j int) bool {
		a, b := hits[i], hits[j]
		// Keep batch scores at their original width. Compare the exact
		// distances exposed to callers, including ties near zero cosine.
		left, right := 1-float64(a.Key), 1-float64(b.Key)
		if left == right {
			return v.id(a.Location) < v.id(b.Location)
		}
		return left < right
	})
}

func prepareFind(d definition, query any) (func(cell) bool, simd.Cosine, bool) {
	var zero simd.Cosine
	switch {
	case d.Dims > 0:
		v, ok := query.([]float32)
		if !ok || len(v) != d.Dims {
			return nil, zero, false
		}
		q, ok := simd.NewCosine(v)
		return nil, q, ok
	case d.Kind == schema.Text:
		pattern, ok := query.(string)
		if !ok {
			return nil, zero, false
		}
		match, err := search.Text(pattern)
		if err != nil {
			return nil, zero, false
		}
		return func(c cell) bool { return match(c.Text) }, zero, true
	default:
		value, ok := schema.CellFrom(query, d)
		return func(c cell) bool { return c == value }, zero, ok
	}
}
