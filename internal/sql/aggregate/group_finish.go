package aggregate

import (
	"cmp"
	"container/heap"
	"context"
	"slices"
	"time"

	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
)

func (p *Plan) Finish(ctx context.Context, out record.Result, offset, limit int) (record.Result, error) {
	if p.block != nil {
		p.flushReal()
	}
	width := len(p.fields)
	keep := min(p.Rows, offset) + min(limit, max(0, p.Rows-offset))
	var ranks *groupRanks
	if len(p.order) > 0 {
		if p.meter != nil {
			if err := p.meter.Reserve(int64(keep+1) * int64(16+40*len(p.order))); err != nil {
				return record.Result{}, err
			}
		}
		ranks = &groupRanks{order: p.order, ids: make([]int, 0, keep), slots: make([]int, keep+1), keys: make([]record.Value, (keep+1)*len(p.order))}
	}
	var seen groupIndex
	var key []record.Value
	if p.distinct {
		key = make([]record.Value, width)
	}
	out.Values = make([]any, 0, min(p.Rows, limit)*width)
	for i := range p.Rows {
		if err := ctx.Err(); err != nil {
			return record.Result{}, err
		}
		p.current = i
		if len(p.orders) > 0 {
			for j, a := range p.aggregates {
				if a.order > 0 {
					state := &p.states[i*len(p.aggregates)+j]
					var start time.Time
					if p.meter != nil && p.meter.Verbose && state.buffer != nil {
						start = time.Now()
						p.meter.Sorted += len(state.buffer.rows)
					}
					if err := state.flush(a, p.orders[a.order-1]); err != nil {
						return record.Result{}, err
					}
					if !start.IsZero() {
						p.meter.SortTime += time.Since(start)
					}
					if p.meter != nil {
						if err := p.meter.Reserve(int64(len(state.data))); err != nil {
							return record.Result{}, err
						}
					}
				}
			}
		}
		if p.having.Read != nil && p.having.Read() != true {
			if p.err != nil {
				return record.Result{}, p.err
			}
			continue
		}
		if p.distinct {
			for j, f := range p.fields {
				key[j] = record.ScalarValue(f.Read())
			}
			if p.err != nil {
				return record.Result{}, p.err
			}
			if _, fresh := seen.find(key); !fresh {
				continue
			}
		}
		if ranks != nil {
			ranks.add(p, i, keep)
			if p.err != nil {
				return record.Result{}, p.err
			}
			continue
		}
		if offset > 0 {
			offset--
			continue
		}
		if err := p.emit(&out); err != nil {
			return record.Result{}, err
		}
		limit--
		if limit == 0 {
			break
		}
	}
	if ranks != nil && len(ranks.ids) > offset {
		var start time.Time
		if p.meter != nil && p.meter.Verbose {
			start = time.Now()
			p.meter.Sorted += len(ranks.ids)
		}
		slices.SortFunc(ranks.ids, ranks.compare)
		if !start.IsZero() {
			p.meter.SortTime += time.Since(start)
		}
		for _, slot := range ranks.ids[offset:] {
			if err := ctx.Err(); err != nil {
				return record.Result{}, err
			}
			p.current = ranks.slots[slot]
			if err := p.emit(&out); err != nil {
				return record.Result{}, err
			}
		}
	}
	return out, ctx.Err()
}

func (p *Plan) emit(out *record.Result) error {
	for _, f := range p.fields {
		out.Values = append(out.Values, f.Read())
	}
	if p.meter != nil && p.err == nil {
		return p.meter.Reserve(limit.RowBytes(out.Values[len(out.Values)-len(p.fields):]))
	}
	return p.err
}

// Heap indices point into fixed slots. The final slot holds the incoming
// candidate. Only the winning groups need their output columns evaluated.
type groupRanks struct {
	order      []groupOrder
	ids, slots []int
	keys       []record.Value
}

func (r *groupRanks) add(p *Plan, index, keep int) {
	pos := len(r.ids)
	width := len(r.order)
	r.slots[pos] = index
	for i, term := range r.order {
		if term.key >= 0 {
			r.keys[pos*width+i] = p.keyData[index*len(p.keys)+term.key]
		} else {
			r.keys[pos*width+i] = record.ScalarValue(term.read())
		}
	}
	if pos < keep {
		r.ids = append(r.ids, pos)
		if len(r.ids) == keep && keep < p.Rows {
			heap.Init(r)
		}
	} else if r.compare(pos, r.ids[0]) < 0 {
		slot := r.ids[0]
		r.slots[slot] = index
		copy(r.keys[slot*width:], r.keys[pos*width:])
		heap.Fix(r, 0)
	}
}
func (r *groupRanks) compare(a, b int) int {
	for i, term := range r.order {
		if c := term.Compare(r.keys[a*len(r.order)+i], r.keys[b*len(r.order)+i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(r.slots[a], r.slots[b])
}
func (r *groupRanks) Len() int           { return len(r.ids) }
func (r *groupRanks) Less(i, j int) bool { return r.compare(r.ids[i], r.ids[j]) > 0 }
func (r *groupRanks) Swap(i, j int)      { r.ids[i], r.ids[j] = r.ids[j], r.ids[i] }
func (r *groupRanks) Push(v any)         { r.ids = append(r.ids, v.(int)) }
func (r *groupRanks) Pop() any {
	last := len(r.ids) - 1
	v := r.ids[last]
	r.ids = r.ids[:last]
	return v
}
