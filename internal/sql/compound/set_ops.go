package compound

import (
	"context"
	"fmt"
	"slices"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A chain uses the first explicit collation per column through its last
// set operation. A trailing UNION ALL appends rows without comparing them.
// Look ahead in the AST so earlier inputs can still be released immediately.
func setCollations(out *Result, next *ast.SelectStatement) error {
	last := next
	for p := next; p.Compound != nil; p = p.Compound {
		if !p.UnionAll.IsValid() {
			last = p.Compound
		}
	}
	width := len(out.Columns)
	for p := next; p != last.Compound; p = p.Compound {
		if len(p.Columns) != width {
			continue
		} // Star expansion is resolved by each stage.
		for i, col := range p.Columns {
			if out.Collations.At(i) != 0 {
				continue
			}
			_, c, err := record.SortExpr(col.Expr, nil)
			if err != nil {
				return err
			}
			out.Collations.Set(i, width, c)
		}
	}
	return nil
}

// The first input supplies the column names. Subsequent VALUES tuples
// append like UNION ALL without needing an explicit set operator.
func combine(ctx context.Context, op *ast.SelectStatement, a, b Result, m *limit.Meter) (Result, error) {
	if a.Columns == nil {
		return b, nil
	}
	w := len(a.Columns)
	if w != len(b.Columns) {
		return Result{}, fmt.Errorf("different column counts in compound query")
	}
	for i, c := range b.Collations {
		if a.Collations.At(i) == 0 {
			a.Collations.Set(i, w, c)
		}
	}
	for i, k := range a.Kinds {
		if k == "null" {
			a.Kinds[i] = b.Kinds[i]
		} else if k != b.Kinds[i] && b.Kinds[i] != "null" {
			a.Kinds[i] = "scalar"
		}
	}
	if op == nil || op.UnionAll.IsValid() {
		if err := m.Buffer((len(a.Values) + len(b.Values)) / w); err != nil {
			return Result{}, err
		}
		a.Values = append(a.Values, b.Values...)
		return a, nil
	}
	set := rowSet{op: op, seen: make(map[string]struct{}), meter: m}
	// Both stages own their buffers. Compact the first emitted side in
	// place: UNION starts on the right, INTERSECT and EXCEPT on the left.
	left := a.Values
	storage := left
	if op.Union.IsValid() {
		storage = b.Values
	}
	a.Values = storage[:0]
	if err := set.merge(ctx, &a, b.Values, true); err != nil {
		return Result{}, err
	}
	err := set.merge(ctx, &a, left, false)
	// Keep empty results nil and release oversized buffers for sparse results.
	if len(a.Values) <= len(storage)/4 {
		a.Values = append([]any(nil), a.Values...)
	} else if len(a.Values) < len(storage) {
		clear(storage[len(a.Values):])
	}
	return a, err
}

type rowSet struct {
	op    *ast.SelectStatement
	seen  map[string]struct{}
	meter *limit.Meter
	buf   []byte
	rows  int
}

// The right side seeds the set. UNION emits those rows immediately.
// INTERSECT consumes matches so a duplicate on the left cannot emit twice.
func (s *rowSet) merge(ctx context.Context, dst *Result, values []any, right bool) error {
	emit := !right || s.op.Union.IsValid()
	intersect := !right && s.op.Intersect.IsValid()
	for row := range slices.Chunk(values, len(dst.Columns)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		include, err := s.include(row, dst.Collations, intersect)
		if err != nil {
			return err
		}
		if !emit || !include {
			continue
		}
		s.rows++
		if err := s.meter.Buffer(s.rows); err != nil {
			return err
		}
		dst.Values = append(dst.Values, row...)
	}
	return nil
}

func (s *rowSet) include(row []any, cols record.Collations, intersect bool) (bool, error) {
	s.buf = encode(s.buf[:0], row, cols)
	n := len(s.seen)
	if intersect {
		delete(s.seen, string(s.buf))
		return len(s.seen) < n, nil
	}
	if _, found := s.seen[string(s.buf)]; found {
		return false, nil
	}
	if err := s.meter.Group(n+1, int64(32+len(s.buf))); err != nil {
		return false, err
	}
	s.seen[string(s.buf)] = struct{}{}
	return true, nil
}

func encode(buf []byte, row []any, cols record.Collations) []byte {
	for i, x := range row {
		buf = record.ScalarValue(x).AppendKey(buf, cols.At(i) == expr.NoCase)
	}
	return buf
}
