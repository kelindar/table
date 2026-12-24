package compound

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

func combine(ctx context.Context, op *ast.SelectStatement, a, b Result, m *limit.Meter) (Result, error) {
	w := len(a.Columns)
	if w != len(b.Columns) {
		return Result{}, fmt.Errorf("different column counts in compound query")
	}
	for i, k := range a.Kinds {
		if k == "null" {
			a.Kinds[i] = b.Kinds[i]
		} else if k != b.Kinds[i] && b.Kinds[i] != "null" {
			a.Kinds[i] = "scalar"
		}
	}
	if op.UnionAll.IsValid() {
		if m != nil {
			if err := m.Buffer((len(a.Values) + len(b.Values)) / w); err != nil {
				return Result{}, err
			}
		}
		a.Values = append(a.Values, b.Values...)
		return a, nil
	}
	set := rowSet{op: op, seen: make(map[string]bool), meter: m}
	left := a.Values
	a.Values = nil
	if err := set.merge(ctx, &a, b.Values, true); err != nil {
		return Result{}, err
	}
	err := set.merge(ctx, &a, left, false)
	return a, err
}

func (s *rowSet) merge(ctx context.Context, dst *Result, values []any, right bool) error {
	for row := range slices.Chunk(values, len(dst.Columns)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		emit, err := s.include(row, right)
		if err != nil {
			return err
		}
		if emit {
			dst.Values = append(dst.Values, row...)
		}
	}
	return nil
}

type rowSet struct {
	op    *ast.SelectStatement
	seen  map[string]bool
	meter *limit.Meter
	buf   []byte
	rows  int
}

func (s *rowSet) include(row []any, right bool) (bool, error) {
	s.buf = encode(s.buf[:0], row)
	emitted, found := s.seen[string(s.buf)]
	if emitted {
		return false, nil
	}
	if !found && s.meter != nil {
		if err := s.meter.Group(len(s.seen)+1, int64(32+len(s.buf))); err != nil {
			return false, err
		}
	}
	switch {
	case s.op.Union.IsValid():
	case right:
		s.seen[string(s.buf)] = false
		return false, nil
	case s.op.Intersect.IsValid() != found:
		return false, nil
	}
	s.seen[string(s.buf)] = true
	s.rows++
	if s.meter != nil {
		return true, s.meter.Buffer(s.rows)
	}
	return true, nil
}

// Normalize integral reals and signed zero for set membership.
func encode(buf []byte, row []any) []byte {
	for _, x := range row {
		v := record.ScalarValue(x)
		if v.Tag == record.RealTag && float64(int64(v.Real)) == v.Real {
			v = record.ScalarValue(int64(v.Real))
		}
		buf = append(buf, v.Tag)
		buf = binary.AppendVarint(buf, v.Int)
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(v.Real))
		buf = binary.AppendUvarint(buf, uint64(len(v.Text)))
		buf = append(buf, v.Text...)
	}
	return buf
}
