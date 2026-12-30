package table

import (
	"context"
	"iter"

	"github.com/kelindar/table/internal/column"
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
		q.Integers = s.integers
	}
	return c.release, nil
}
