package sql

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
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
	op, kind          string
	filter, key       int
	source, separator string
	input             int // -1 for COUNT(*)
	distinct, nocase  bool
	order             int
	quantile          float64
}

type accumulator struct {
	count int64
	value
	seen   map[value]struct{}
	data   []byte
	buffer *aggregateBuffer
}

func (s *accumulator) add(a aggregate, v value) error {
	if !v.valid && a.op != "json_group_array" && a.op != "json_group_object" {
		return nil
	}
	if a.distinct {
		if s.seen == nil {
			s.seen = make(map[value]struct{})
		}
		key := v
		if a.nocase {
			key.s = strings.ToLower(key.s)
		}
		if _, ok := s.seen[key]; ok {
			return nil
		}
		s.seen[key] = struct{}{}
	}
	if a.op == "count_if" && v.i == 0 {
		return nil
	}
	s.count++
	switch a.op {
	case "bool_and", "bool_or":
		if s.count == 1 || a.op == "bool_or" && v.i != 0 || a.op == "bool_and" && v.i == 0 {
			s.value = v
		}
	case "variance", "var_pop", "var_samp", "stddev", "stddev_pop", "stddev_samp":
		// Welford's online variance. The mean and squared deviations use
		// separate slots, independent of the number of samples.
		if s.buffer == nil {
			s.buffer = new(aggregateBuffer)
		}
		x := v.f + float64(v.i)
		d := x - s.f
		s.f += d / float64(s.count)
		s.buffer.m2 += d * (x - s.f)
		if math.IsInf(s.buffer.m2, 0) || math.IsNaN(s.buffer.m2) {
			return fmt.Errorf("non-finite %s", a.op)
		}
	case "median", "percentile", "percentile_cont":
		if s.buffer == nil {
			s.buffer = new(aggregateBuffer)
		}
		s.buffer.samples = append(s.buffer.samples, v.f+float64(v.i))
	case "group_concat":
		if s.count > 1 {
			s.data = append(s.data, a.separator...)
		}
		if a.source == "text" {
			s.data = append(s.data, v.s...)
		} else {
			s.data = fmt.Append(s.data, v.result(a.source))
		}
	case "json_group_array", "json_group_object":
		if s.count > 1 {
			s.data = append(s.data, ',')
		}
		if a.op == "json_group_object" {
			var err error
			s.data, err = jsontext.AppendQuote(s.data, a.separator)
			if err != nil {
				return err
			}
			s.data = append(s.data, ':')
		}
		var err error
		s.data, err = v.appendJSON(s.data, a.source)
		return err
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
			if a.nocase {
				c = strings.Compare(strings.ToLower(v.s), strings.ToLower(s.s))
			}
		}
		if s.count == 1 || a.op == "min" && c < 0 || a.op == "max" && c > 0 {
			s.value = v
		}
	}
	return nil
}

func (s *accumulator) result(a aggregate) any {
	if a.op == "count" || a.op == "count_if" {
		return s.count
	}
	if a.op == "json_group_array" || a.op == "json_group_object" {
		left, right := byte('['), byte(']')
		if a.op == "json_group_object" {
			left, right = '{', '}'
		}
		result := make([]byte, len(s.data)+2)
		result[0] = left
		copy(result[1:], s.data)
		result[len(result)-1] = right
		return result
	}
	if s.count == 0 {
		return nil
	}
	if a.op == "group_concat" {
		return string(s.data)
	}
	switch a.op {
	case "variance", "var_pop", "var_samp", "stddev", "stddev_pop", "stddev_samp":
		n := s.count
		if strings.HasSuffix(a.op, "_samp") {
			n--
		}
		if n == 0 {
			return nil
		}
		v := s.buffer.m2 / float64(n)
		if strings.HasPrefix(a.op, "stddev") {
			return math.Sqrt(v)
		}
		return v
	case "median", "percentile", "percentile_cont":
		samples := s.buffer.samples
		if !s.buffer.sorted {
			slices.Sort(samples)
			s.buffer.sorted = true
		}
		index := a.quantile * float64(len(samples)-1)
		i := int(index)
		frac := index - float64(i)
		return samples[i]*(1-frac) + samples[min(i+1, len(samples)-1)]*frac
	}
	if a.op == "avg" {
		return s.f / float64(s.count)
	}
	return s.value.result(a.kind)
}

// Append common scalar cells directly into the group's growing buffer.
func (v value) appendJSON(dst []byte, kind string) ([]byte, error) {
	if !v.valid {
		return append(dst, "null"...), nil
	}
	switch kind {
	case "text":
		return jsontext.AppendQuote(dst, v.s)
	case "integer":
		return strconv.AppendInt(dst, v.i, 10), nil
	case "number":
		return strconv.AppendFloat(dst, v.f, 'g', -1, 64), nil
	case "boolean":
		return strconv.AppendBool(dst, v.i != 0), nil
	case "json":
		return append(dst, v.s...), nil
	}
	data, err := json.Marshal(v.result(kind))
	return append(dst, data...), err
}

// Only ordered and statistical aggregates need extra storage.
type aggregateBuffer struct {
	samples []float64
	sorted  bool
	m2      float64
	rows    []orderedValue
	keys    []value
}

type orderedValue struct {
	value
	key    string
	offset int
}

func (s *accumulator) enqueue(row *table.RowReader, order []sortField, v value, key string) {
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	b := s.buffer
	b.rows = append(b.rows, orderedValue{v, key, len(b.keys)})
	for _, f := range order {
		b.keys = append(b.keys, readValue(f.expression, row))
	}
}

func (s *accumulator) flush(a aggregate, order []sortField) error {
	b := s.buffer
	if b == nil {
		return nil
	}
	slices.SortFunc(b.rows, func(x, y orderedValue) int {
		for i, f := range order {
			if c := f.compare(b.keys[x.offset+i], b.keys[y.offset+i]); c != 0 {
				return c
			}
		}
		return cmp.Compare(x.offset, y.offset)
	})
	for _, r := range b.rows {
		a.separator = r.key
		if err := s.add(a, r.value); err != nil {
			return err
		}
	}
	s.buffer = nil
	return nil
}
