package table

import (
	"context"
	"iter"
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
