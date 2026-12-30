package aggregate

import (
	"cmp"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
)

const (
	kindNull    = "null"
	kindInteger = "integer"
	kindNumber  = "number"
	kindBoolean = "boolean"
)

// Output expressions can share a sample set but request different percentiles.
type resultSpec struct {
	*reducer
	kind     string
	quantile float64
}

type aggregate struct {
	resultSpec
	shift             int64
	filter            int
	source, separator string
	input, key        int // -1 for absent inputs
	distinct, nocase  bool
	direct            inputKind // Update the accumulator without building a generic input.
	order             int
}

type accumulator struct {
	count int64
	record.Value
	seen   record.KeySet
	data   []byte
	buffer *aggregateBuffer
}

func (s *accumulator) storage() *aggregateBuffer {
	if s.buffer == nil {
		s.buffer = new(aggregateBuffer)
	}
	return s.buffer
}

func (s *accumulator) add(a *aggregate, v input, meter *limit.Meter) error {
	if !v.Valid && a.reducer.input != jsonInput {
		return nil
	}
	if a.distinct {
		fresh, err := s.seen.Add(v.Key(a.nocase), meter)
		if err != nil || !fresh {
			return err
		}
	}
	if a.op == "count_if" && v.Int == 0 {
		return nil
	}
	s.count++
	if a.step == nil {
		return nil
	}
	before := len(s.data)
	if err := a.step(s, a, v); err != nil || meter == nil {
		return err
	}
	return s.charge(a, meter, v, len(s.data)-before)
}

// Fixed-size reducers are covered by the group. MODE retains one entry per
// key regardless of how often that value occurs.
func (s *accumulator) charge(a *aggregate, meter *limit.Meter, v input, size int) error {
	switch {
	case a.reducer.input == quantileInput:
		return meter.Reserve(8)
	case a.op == "mode":
		key := v.Key(a.nocase)
		if s.buffer.frequencies[key] == 1 {
			return meter.Key(len(s.buffer.frequencies), int64(48+len(key.Text)))
		}
	case size > 0:
		return meter.Reserve(int64(size))
	}
	return nil
}

func (s *accumulator) result(a resultSpec) any {
	if s.count == 0 && !a.onEmpty {
		return nil
	}
	if a.finish != nil {
		return a.finish(s, a)
	}
	return s.Value.Result(a.kind)
}
func addVariance(s *accumulator, a *aggregate, v input) error {
	// Welford's online variance. The mean and squared deviations use
	// separate slots, independent of the number of samples.
	b := s.storage()
	x := v.Real + float64(v.Int)
	d := x - s.Real
	s.Real += d / float64(s.count)
	b.moment += d * (x - s.Real)
	if math.IsInf(b.moment, 0) || math.IsNaN(b.moment) {
		return fmt.Errorf("non-finite %s", a.op)
	}
	return nil
}
func addSample(s *accumulator, _ *aggregate, v input) error {
	b := s.storage()
	b.sorted = false
	b.samples = append(b.samples, v.Real+float64(v.Int))
	return nil
}
func addText(s *accumulator, a *aggregate, v input) error {
	if s.count > 1 {
		s.data = append(s.data, v.key...)
	}
	if a.source == "text" {
		s.data = append(s.data, v.Text...)
	} else {
		s.data = fmt.Append(s.data, v.Result(a.source))
	}
	return nil
}
func addJSON(s *accumulator, a *aggregate, v input) error {
	if s.count > 1 {
		s.data = append(s.data, ',')
	}
	if a.op == objectOp {
		var err error
		s.data, err = jsontext.AppendQuote(s.data, v.key)
		if err != nil {
			return err
		}
		s.data = append(s.data, ':')
	}
	var err error
	s.data, err = v.AppendJSON(s.data, a.source)
	return err
}
func addFirst(s *accumulator, _ *aggregate, v input) error {
	if s.count == 1 {
		s.Value = v.Value
	}
	return nil
}
func addMode(s *accumulator, a *aggregate, v input) error {
	if s.buffer == nil {
		s.buffer = &aggregateBuffer{frequencies: make(map[record.Value]int)}
	}
	key := v.Key(a.nocase)
	s.buffer.frequencies[key]++
	if n := s.buffer.frequencies[key]; n > s.buffer.best {
		s.buffer.best = n
		s.Value = v.Value
	}
	return nil
}
func addSum(s *accumulator, a *aggregate, v input) error {
	return s.sum(a, v.Int, v.Real)
}

func (s *accumulator) sum(a *aggregate, integer int64, number float64) error {
	s.Valid = true
	if a.kind == kindInteger {
		return s.sumIntegers(a.shift, integer)
	}
	s.Real += number + float64(integer)
	if math.IsInf(s.Real, 0) {
		return fmt.Errorf("non-finite %s", a.op)
	}
	return nil
}

func (s *accumulator) sumIntegers(shift int64, values ...int64) error {
	total := s.Int
	for _, v := range values {
		term, ok := expr.AddInt(v, shift)
		if !ok {
			return fmt.Errorf("evaluate SQL expression: integer overflow")
		}
		total, ok = expr.AddInt(total, term)
		if !ok {
			return fmt.Errorf("integer overflow in SUM")
		}
	}
	s.Int = total
	return nil
}

func addExtremum(s *accumulator, a *aggregate, v input) error {
	s.extremum(a, v.Value)
	return nil
}

func (s *accumulator) extremum(a *aggregate, v record.Value) {
	order := record.Direction{Desc: a.op == "max" || a.op == "bool_or", NoCase: a.nocase, NullsLast: true}
	if order.Compare(&v, &s.Value) < 0 {
		s.Value = v
	}
}
func finishJSON(s *accumulator, a resultSpec) any {
	left, right := byte('['), byte(']')
	if a.op == objectOp {
		left, right = '{', '}'
	}
	result := make([]byte, len(s.data)+2)
	result[0] = left
	copy(result[1:], s.data)
	result[len(result)-1] = right
	return result
}

func finishMoment(s *accumulator, a resultSpec) any {
	b := s.buffer
	if a.op == "corr" {
		if b.xx == 0 || b.yy == 0 {
			return nil
		}
		return b.moment / math.Sqrt(b.xx) / math.Sqrt(b.yy)
	}
	n := s.count
	if strings.HasSuffix(a.op, "_samp") {
		n--
	}
	if n == 0 {
		return nil
	}
	v := b.moment / float64(n)
	if strings.HasPrefix(a.op, "stddev") {
		return math.Sqrt(v)
	}
	return v
}

func finishWeighted(s *accumulator, _ resultSpec) any {
	if s.buffer.sum == 0 {
		return nil
	}
	return s.Real / s.buffer.sum
}

func finishQuantile(s *accumulator, a resultSpec) any {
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
	frequencies    map[record.Value]int
	best           int
	key            record.Value
	sum, xx, yy, y float64
	samples        []float64
	sorted         bool
	moment         float64 // Centered sum of squares or cross products.
	rows           []orderedValue
	keys           []record.Value
}

// An input retains its JSON object key or text separator through ordering.
type input struct {
	record.Value
	key string
}

type orderedValue struct {
	input
	offset int
}

func (s *accumulator) enqueue(row *table.RowReader, order record.Order, v input, meter *limit.Meter) error {
	b := s.storage()
	if err := meter.Buffer(len(b.rows) + 1); err != nil {
		return err
	}
	start := len(b.keys)
	b.rows = append(b.rows, orderedValue{v, start})
	b.keys = order.Append(b.keys, row)
	if meter == nil {
		return nil
	}
	return meter.Reserve(int64(64+len(v.Text)+len(v.key)) + record.KeyBytes(b.keys[start:]))
}

func (s *accumulator) flush(a *aggregate, order record.Order, meter *limit.Meter) error {
	b := s.buffer
	if b == nil {
		return nil
	}
	record.Sort(meter, b.rows, func(x, y orderedValue) int {
		if c := order.Compare(b.keys, x.offset, y.offset); c != 0 {
			return c
		}
		return cmp.Compare(x.offset, y.offset)
	})
	for _, r := range b.rows {
		if err := s.add(a, r.input, meter); err != nil {
			return err
		}
	}
	return nil
}

func numberKind(k string) bool { return k == kindInteger || k == kindNumber || k == kindNull }
func (s *accumulator) pair(a *aggregate, x, y record.Value) error {
	if !x.Valid || !y.Valid {
		return nil
	}
	b := s.storage()
	s.count++
	if a.op == "arg_min" || a.op == "arg_max" {
		order := record.Direction{Desc: a.op == "arg_max", NoCase: a.nocase, NullsLast: true}
		if order.Compare(&y, &b.key) < 0 {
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
		b.moment += dx * (v - b.y)
	}
	if math.IsInf(s.Real, 0) || math.IsInf(b.sum, 0) || math.IsInf(b.moment, 0) || math.IsNaN(b.moment) {
		return fmt.Errorf("non-finite %s", a.op)
	}
	return nil
}
