package sql

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/kelindar/table"
)

// Each slot has a fixed SQL type. Keep numbers unboxed and use comparable
// keys so NULLs group together and an empty string stays distinct from NULL.
type value struct {
	i     int64
	f     float64
	s     string
	valid bool
	tag   byte
}

func readValue(f expression, r *table.RowReader) value {
	switch {
	case f.number != nil:
		n, ok := f.number(r)
		return value{f: n, valid: ok}
	case f.integer != nil:
		n, ok := f.integer(r)
		return value{i: n, valid: ok}
	case f.kind == "text" && f.name != "" && f.name != "_id":
		s, ok := r.Get[string](f.name)
		return value{s: s, valid: ok}
	}
	return scalarValue(f.read(r))
}

const (
	integerTag byte = iota + 1
	realTag
	booleanTag
	textTag
	dateTag
	blobTag
	vectorTag
)

func scalarValue(x any) value {
	v := value{valid: true}
	switch x := x.(type) {
	case nil:
		return value{}
	case int64:
		v.tag = integerTag
		v.i = x
	case float64:
		v.tag = realTag
		v.f = x
	case bool:
		v.tag = booleanTag
		if x {
			v.i = 1
		}
	case time.Time:
		v.tag = dateTag
		v.i = x.UnixNano()
	case string:
		v.tag = textTag
		v.s = x
	case []byte:
		v.tag = blobTag
		v.s = string(x)
	case []float32:
		v.tag = vectorTag
		buf := make([]byte, 0, len(x)*4)
		for _, n := range x {
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(n))
		}
		v.s = string(buf)
	}
	return v
}

func (v value) result(kind string) any {
	if !v.valid {
		return nil
	}
	if kind == "scalar" {
		kind = [...]string{"null", "integer", "number", "boolean", "text", "date", "blob", "vector"}[v.tag]
	}
	switch kind {
	case "integer":
		return v.i
	case "number":
		return v.f
	case "boolean":
		return v.i != 0
	case "date":
		return time.Unix(0, v.i).UTC()
	case "text":
		return v.s
	case "blob", "json":
		return []byte(v.s)
	case "vector":
		vec := make([]float32, len(v.s)/4)
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32([]byte(v.s[i*4 : i*4+4])))
		}
		return vec
	}
	return nil
}

// A single-column group needs no encoding. For multiple columns reuse the
// lookup buffer and copy the length-delimited key only for a new group.
type groupIndex struct {
	single map[value]int
	multi  map[string]int
	buf    []byte
}

func (m *groupIndex) find(key []value) (int, bool) {
	if len(key) == 1 {
		if m.single == nil {
			m.single = make(map[value]int)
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
		if !v.valid {
			buf = append(buf, 0)
			continue
		}
		buf = append(buf, v.tag+1)
		buf = binary.AppendVarint(buf, v.i)
		if v.f == 0 {
			v.f = 0
		} // normalize negative zero
		buf = binary.AppendUvarint(buf, math.Float64bits(v.f))
		buf = binary.AppendUvarint(buf, uint64(len(v.s)))
		buf = append(buf, v.s...)
	}
	m.buf = buf
	if i, ok := m.multi[string(buf)]; ok {
		return i, false
	}
	i := len(m.multi)
	m.multi[string(buf)] = i
	return i, true
}

type aggregate struct {
	op, kind string
	input    int // -1 for COUNT(*)
	distinct bool
}

type accumulator struct {
	count int64
	value
	seen map[value]struct{}
}

func (s *accumulator) add(a aggregate, v value) error {
	if !v.valid {
		return nil
	}
	if a.distinct {
		if s.seen == nil {
			s.seen = make(map[value]struct{})
		}
		if _, ok := s.seen[v]; ok {
			return nil
		}
		s.seen[v] = struct{}{}
	}
	s.count++
	switch a.op {
	case "sum", "avg":
		if a.kind == "integer" {
			z := s.i + v.i
			if (v.i >= 0) != (z >= s.i) {
				return fmt.Errorf("integer overflow in SUM")
			}
			s.i = z
		} else {
			s.f += v.f + float64(v.i)
			if math.IsInf(s.f, 0) {
				return fmt.Errorf("non-finite %s", a.op)
			}
		}
		s.valid = true
	case "min", "max":
		c := cmp.Compare(v.i, s.i)
		switch a.kind {
		case "scalar":
			c = direction{}.compare(v, s.value)
		case "number":
			c = cmp.Compare(v.f, s.f)
		case "text", "blob", "json":
			c = cmp.Compare(v.s, s.s)
		}
		if s.count == 1 || a.op == "min" && c < 0 || a.op == "max" && c > 0 {
			s.value = v
		}
	}
	return nil
}

func (s *accumulator) result(a aggregate) any {
	if a.op == "count" {
		return s.count
	}
	if s.count == 0 {
		return nil
	}
	if a.op == "avg" {
		return s.f / float64(s.count)
	}
	return s.value.result(a.kind)
}
