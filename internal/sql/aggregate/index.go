package aggregate

import (
	"math"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
)

// Plain numbers and text are indexed directly. Other keys share the
// same length-delimited encoding as compound queries.
type groupIndex struct {
	numeric map[uint64]int
	missing int
	stored  strings.Builder
	multi   map[string]int
	buf     []byte
}

func (m *groupIndex) null() (int, bool) {
	if m.missing != 0 {
		return m.missing - 1, false
	}
	m.missing = len(m.multi) + len(m.numeric) + 1
	return m.missing - 1, true
}

// Keys have a fixed type per slot. Normalize signed zero and keep NULL
// outside the numeric map so every bit pattern remains usable.
func (m *groupIndex) number(v record.Value) (int, bool) {
	if !v.Valid {
		return m.null()
	}
	k := uint64(v.Int)
	if v.Real != 0 {
		k = math.Float64bits(v.Real)
	}
	if i, ok := m.numeric[k]; ok {
		return i, false
	}
	if m.numeric == nil {
		m.numeric = make(map[uint64]int)
	}
	i := len(m.numeric)
	if m.missing != 0 {
		i++
	}
	m.numeric[k] = i
	return i, true
}

// A borrowed text key needs a stable copy only the first time it occurs.
func (m *groupIndex) text(row *table.RowReader, f record.Expression, v *record.Value, fold bool) (int, bool) {
	borrowed := f.DirectText()
	if borrowed {
		var id int64
		v.Text, id, v.Valid = row.BorrowTextKey(f.Name)
		if id > 0 && !fold {
			return m.number(record.Value{Int: id, Valid: true})
		}
	} else {
		*v = record.ReadValue(f, row)
	}
	if !v.Valid {
		return m.null()
	}
	key := v.Text
	if fold {
		key = strings.ToLower(key)
	}
	if i, ok := m.multi[key]; ok {
		return i, false
	}
	if m.multi == nil {
		m.multi = make(map[string]int)
	}
	i := len(m.multi)
	if m.missing != 0 {
		i++
	}
	if borrowed {
		v.Text = m.save([]byte(v.Text))
		if !fold || key == v.Text {
			key = v.Text
		}
	}
	m.multi[key] = i
	return i, true
}

func (m *groupIndex) find(key []record.Value, fold record.Collations) (int, bool) {
	buf := m.buf[:0]
	for i, v := range key {
		buf = v.AppendKey(buf, fold.At(i) == expr.NoCase)
	}
	return m.insert(buf)
}

func (m *groupIndex) insert(buf []byte) (int, bool) {
	if m.multi == nil {
		m.multi = make(map[string]int)
	}
	m.buf = buf
	if i, ok := m.multi[string(buf)]; ok {
		return i, false
	}
	i := len(m.multi)
	m.multi[m.save(buf)] = i
	return i, true
}

// Store borrowed strings and encoded keys in blocks. Start a new block
// when full so growing the builder never copies earlier groups.
func (m *groupIndex) save(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	if m.stored.Cap()-m.stored.Len() < len(data) {
		m.stored.Reset()
		m.stored.Grow(max(1024, len(data)))
	}
	start := m.stored.Len()
	m.stored.Write(data)
	return m.stored.String()[start:]
}
