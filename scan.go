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

func (t *Table) directCursor(ctx context.Context, q *column.Seek, reader *RowReader) (func() (Row, bool), func(), error) {
	s, err := t.scan(ctx, 0)
	if err != nil {
		return nil, nil, err
	}
	c, ok := (*q.Scratch).(*directCursor)
	if !ok {
		c = new(directCursor)
		c.next = func() bool {
			r := c.reader
			r.row.data = nil
			if r.doc != nil {
				*r.doc = jsonField{}
			}
			return c.advance(&r.row)
		}
		c.release = func() { c.scan, c.reader = scan{}, nil }
		*q.Scratch = c
	}
	c.scan, c.reader = s, reader
	c.reader.Reset(t.row("", nil))
	q.NextDirect = c.next
	return nil, c.release, nil
}
