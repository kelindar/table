package aggregate

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/kelindar/table/internal/sql/record"
)

// A single-column group needs no encoding. For multiple columns reuse the
// lookup buffer and copy the length-delimited key only for a new group.
type groupIndex struct {
	numeric map[uint64]int
	missing int
	single  map[record.Value]int
	multi   map[string]int
	buf     []byte
}

// Keys have a fixed type per slot. Normalize signed zero and keep NULL
// outside the numeric map so every bit pattern remains usable.
func (m *groupIndex) number(v record.Value) (int, bool) {
	if !v.Valid {
		if m.missing != 0 {
			return m.missing - 1, false
		}
		m.missing = len(m.numeric) + 1
		return m.missing - 1, true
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
func (m *groupIndex) text(v record.Value, original *record.Value) (int, bool) {
	if !v.Valid {
		if m.missing != 0 {
			return m.missing - 1, false
		}
		m.missing = len(m.multi) + len(m.numeric) + 1
		return m.missing - 1, true
	}
	if i, ok := m.multi[v.Text]; ok {
		return i, false
	}
	if m.multi == nil {
		m.multi = make(map[string]int)
	}
	i := len(m.multi)
	if m.missing != 0 {
		i++
	}
	original.Text = strings.Clone(original.Text)
	if v.Text == original.Text {
		v.Text = original.Text
	} else {
		v.Text = strings.Clone(v.Text)
	}
	m.multi[v.Text] = i
	return i, true
}

func (m *groupIndex) find(key []record.Value) (int, bool) {
	if len(key) == 1 {
		if m.single == nil {
			m.single = make(map[record.Value]int)
		}
		if i, ok := m.single[key[0]]; ok {
			return i, false
		}
		i := len(m.single)
		m.single[key[0]] = i
		return i, true
	}
	if m.multi == nil {
		m.multi = make(map[string]int)
	}
	buf := m.buf[:0]
	for _, v := range key {
		if !v.Valid {
			buf = append(buf, 0)
			continue
		}
		buf = append(buf, v.Tag+1)
		buf = binary.AppendVarint(buf, v.Int)
		if v.Real == 0 {
			v.Real = 0
		} // normalize negative zero
		buf = binary.AppendUvarint(buf, math.Float64bits(v.Real))
		buf = binary.AppendUvarint(buf, uint64(len(v.Text)))
		buf = append(buf, v.Text...)
	}
	m.buf = buf
	if i, ok := m.multi[string(buf)]; ok {
		return i, false
	}
	i := len(m.multi)
	m.multi[string(buf)] = i
	return i, true
}
