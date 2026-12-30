package aggregate

import (
	"math"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
)

// Presence bits keep NULL distinct from zero across the full int64 range.
type integerPair struct {
	left, right       int64
	hasLeft, hasRight bool
}

type textPair struct {
	n             int64
	text          string
	hasN, hasText bool
}

type groupIndex struct {
	fullPairs     bool // Previous scan had more secondary keys than distinct integers.
	mixed         map[textPair]int
	pairs         map[integerPair]int
	numeric       map[uint64]int
	missing, hint int
	stored        strings.Builder
	multi         map[string]int
	buf           []byte
}

// NULL belongs to the same sequence of groups but lives outside the map.
func (m *groupIndex) add[K comparable](index *map[K]int, key K, i int) (int, bool) {
	if *index == nil {
		*index = make(map[K]int, m.hint)
	}
	if m.missing != 0 {
		i++
	}
	(*index)[key] = i
	return i, true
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
	return m.lookup(&m.numeric, k)
}

// Packed and full-width pairs share a group sequence.
func (m *groupIndex) lookup[K comparable](index *map[K]int, k K) (int, bool) {
	if i, ok := (*index)[k]; ok {
		return i, false
	}
	i, fresh := m.add(index, k, len(m.numeric)+len(m.pairs)+len(m.mixed)+len(m.multi))
	m.hint = 0
	return i, fresh
}

// A borrowed text key needs a stable copy only the first time it occurs.
func (m *groupIndex) text(row *table.RowReader, shared *record.ScanKey, f record.Expression, v *record.Value, fold bool) (int, bool) {
	borrowed := f.DirectText()
	if borrowed && shared == nil {
		var id int64
		v.Text, id, v.Valid = row.BorrowTextKey(f.Name)
		if id > 0 && !fold {
			return m.number(record.Value{Int: id, Valid: true})
		}
	} else {
		*v = shared.Borrow(&f, row)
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
	if borrowed {
		v.Text = m.save([]byte(v.Text))
		if !fold || key == v.Text {
			key = v.Text
		}
	}
	return m.add(&m.multi, key, len(m.multi))
}

// DISTINCT supplies an encoded tuple without borrowed fields.
func (p *Plan) insert(buf []byte, key []record.Value) (int, bool) {
	m := &p.index
	m.buf = buf
	if i, ok := m.multi[string(buf)]; ok {
		return i, false
	}
	// AppendKey ends with the last field's bytes. Reuse that suffix
	// unless case folding changed the spelling needed for projection.
	stored := m.save(buf)
	for i, v := range key {
		switch {
		case v.Text == "" || !p.keys[i].BorrowedKey():
			continue
		case i == len(key)-1 && strings.HasSuffix(stored, v.Text):
			key[i].Text = stored[len(stored)-len(v.Text):]
		default:
			key[i].Text = m.save([]byte(v.Text))
		}
	}
	return m.add(&m.multi, stored, len(m.multi))
}

// Store borrowed strings and encoded keys in blocks. Start a new block
// when full so growing the builder never copies earlier groups.
func (m *groupIndex) save(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	if m.stored.Cap()-m.stored.Len() < len(data) {
		m.stored.Reset()
		m.stored.Grow(max(1024, min(m.hint, 32<<10), len(data)))
	}
	start := m.stored.Len()
	m.stored.Write(data)
	return m.stored.String()[start:]
}
