package aggregate

import (
	"cmp"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
)

type aggregate struct {
	*reducer
	kind              string
	filter, key       int
	source, separator string
	input             int // -1 for COUNT(*)
	distinct, nocase  bool
	order             int
	quantile          float64
}

type accumulator struct {
	count int64
	record.Value
	seen   map[record.Value]struct{}
	data   []byte
	buffer *aggregateBuffer
}

func (s *accumulator) add(a aggregate, v record.Value) error {
	if !v.Valid && a.reducer.input != jsonInput {
		return nil
	}
	if a.distinct {
		if s.seen == nil {
			s.seen = make(map[record.Value]struct{})
		}
		key := v
		if a.nocase {
			key.Text = strings.ToLower(key.Text)
		}
		if _, ok := s.seen[key]; ok {
			return nil
		}
		s.seen[key] = struct{}{}
	}
	if a.op == "count_if" && v.Int == 0 {
		return nil
	}
	s.count++
	if a.step != nil {
		return a.step(s, a, v)
	}
	return nil
}
func (s *accumulator) result(a aggregate) any {
	if s.count == 0 && !a.onEmpty {
		return nil
	}
	if a.finish != nil {
		return a.finish(s, a)
	}
	return s.Value.Result(a.kind)
}
func addBool(s *accumulator, a aggregate, v record.Value) error {
	if s.count == 1 || a.op == "bool_or" && v.Int != 0 || a.op == "bool_and" && v.Int == 0 {
		s.Value = v
	}
	return nil
}
func addVariance(s *accumulator, a aggregate, v record.Value) error {
	// Welford's online variance. The mean and squared deviations use
	// separate slots, independent of the number of samples.
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	x := v.Real + float64(v.Int)
	d := x - s.Real
	s.Real += d / float64(s.count)
	s.buffer.m2 += d * (x - s.Real)
	if math.IsInf(s.buffer.m2, 0) || math.IsNaN(s.buffer.m2) {
		return fmt.Errorf("non-finite %s", a.op)
	}
	return nil
}
func addSample(s *accumulator, a aggregate, v record.Value) error {
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	s.buffer.sorted = false
	s.buffer.samples = append(s.buffer.samples, v.Real+float64(v.Int))
	return nil
}
func addText(s *accumulator, a aggregate, v record.Value) error {
	if s.count > 1 {
		s.data = append(s.data, a.separator...)
	}
	if a.source == "text" {
		s.data = append(s.data, v.Text...)
	} else {
		s.data = fmt.Append(s.data, v.Result(a.source))
	}
	return nil
}
func addJSON(s *accumulator, a aggregate, v record.Value) error {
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
	s.data, err = v.AppendJSON(s.data, a.source)
	return err
}
func addFirst(s *accumulator, a aggregate, v record.Value) error {
	if s.count == 1 {
		s.Value = v
	}
	return nil
}
func addMode(s *accumulator, a aggregate, v record.Value) error {
	if s.buffer == nil {
		s.buffer = &aggregateBuffer{frequencies: make(map[record.Value]int)}
	}
	key := v
	if a.nocase {
		key.Text = strings.ToLower(v.Text)
	}
	s.buffer.frequencies[key]++
	if n := s.buffer.frequencies[key]; n > s.buffer.best {
		s.buffer.best = n
		s.Value = v
	}
	return nil
}
func addSum(s *accumulator, a aggregate, v record.Value) error {
	if a.kind == "integer" {
		z := s.Int + v.Int
		if (v.Int >= 0) != (z >= s.Int) {
			return fmt.Errorf("integer overflow in SUM")
		}
		s.Int = z
	} else {
		s.Real += v.Real + float64(v.Int)
		if math.IsInf(s.Real, 0) {
			return fmt.Errorf("non-finite %s", a.op)
		}
	}
	s.Valid = true
	return nil
}
func addExtremum(s *accumulator, a aggregate, v record.Value) error {
	c := cmp.Compare(v.Int, s.Int)
	switch a.kind {
	case "scalar":
		c = record.Direction{}.Compare(v, s.Value)
	case "number":
		c = cmp.Compare(v.Real, s.Real)
	case "text", "blob", "json":
		c = cmp.Compare(v.Text, s.Text)
		if a.nocase {
			c = strings.Compare(strings.ToLower(v.Text), strings.ToLower(s.Text))
		}
	}
	if s.count == 1 || a.op == "min" && c < 0 || a.op == "max" && c > 0 {
		s.Value = v
	}
	return nil
}
func finishJSON(s *accumulator, a aggregate) any {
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
func finishVariance(s *accumulator, a aggregate) any {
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
}
func finishWeighted(s *accumulator, a aggregate) any {
	if s.buffer.sum == 0 {
		return nil
	}
	return s.Real / s.buffer.sum
}
func finishPair(s *accumulator, a aggregate) any {
	b := s.buffer
	if a.op == "corr" {
		if b.xx == 0 || b.yy == 0 {
			return nil
		}
		return b.xy / math.Sqrt(b.xx) / math.Sqrt(b.yy)
	}
	n := s.count
	if a.op == "covar_samp" {
		n--
	}
	if n == 0 {
		return nil
	}
	return b.xy / float64(n)
}
func finishQuantile(s *accumulator, a aggregate) any {
	samples := s.buffer.samples
	if !s.buffer.sorted {
		slices.Sort(samples)
		s.buffer.sorted = true
	}
	index := a.quantile * float64(len(samples)-1)
	i := int(index)
	if a.op == "percentile_disc" {
		return samples[i]
	}
	frac := index - float64(i)
	return samples[i]*(1-frac) + samples[min(i+1, len(samples)-1)]*frac
}

// Only ordered and statistical aggregates need extra storage.
type aggregateBuffer struct {
	frequencies        map[record.Value]int
	best               int
	key                record.Value
	sum, xx, yy, xy, y float64
	samples            []float64
	sorted             bool
	m2                 float64
	rows               []orderedValue
	keys               []record.Value
}

type orderedValue struct {
	record.Value
	key    string
	offset int
}

func (s *accumulator) enqueue(row *table.RowReader, order []record.SortField, v record.Value, key string) {
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	b := s.buffer
	b.rows = append(b.rows, orderedValue{v, key, len(b.keys)})
	for _, f := range order {
		b.keys = append(b.keys, record.ReadValue(f.Expression, row))
	}
}

func (s *accumulator) flush(a aggregate, order []record.SortField) error {
	b := s.buffer
	if b == nil {
		return nil
	}
	slices.SortFunc(b.rows, func(x, y orderedValue) int {
		for i, f := range order {
			if c := f.Compare(b.keys[x.offset+i], b.keys[y.offset+i]); c != 0 {
				return c
			}
		}
		return cmp.Compare(x.offset, y.offset)
	})
	for _, r := range b.rows {
		a.separator = r.key
		if err := s.add(a, r.Value); err != nil {
			return err
		}
	}
	return nil
}

func numberKind(k string) bool { return k == "integer" || k == "number" || k == "null" }
func (s *accumulator) pair(a aggregate, x, y record.Value) error {
	if !x.Valid || !y.Valid {
		return nil
	}
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	b := s.buffer
	s.count++
	if a.op == "arg_min" || a.op == "arg_max" {
		c := record.Direction{}.Compare(y, b.key)
		if s.count == 1 || a.op == "arg_min" && c < 0 || a.op == "arg_max" && c > 0 {
			s.Value = x
			b.key = y
		}
		return nil
	}
	u, v := x.Real+float64(x.Int), y.Real+float64(y.Int)
	if a.op == "weighted_avg" {
		s.Real += u * v
		b.sum += v
	} else {
		// Online centered sums avoid subtracting large uncentered products.
		dx, dy := u-s.Real, v-b.y
		s.Real += dx / float64(s.count)
		b.y += dy / float64(s.count)
		b.xx += dx * (u - s.Real)
		b.yy += dy * (v - b.y)
		b.xy += dx * (v - b.y)
	}
	if math.IsInf(s.Real, 0) || math.IsInf(b.sum, 0) || math.IsInf(b.xy, 0) || math.IsNaN(b.xy) {
		return fmt.Errorf("non-finite %s", a.op)
	}
	return nil
}
