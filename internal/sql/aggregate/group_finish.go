package aggregate

import (
	"cmp"
	"context"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/sql/record"
)

func (p *Plan) Finish(ctx context.Context, out record.Result, offset, limit int) (record.Result, error) {
	if p.block != nil {
		p.flushReal()
	}
	if limit == 0 {
		return out, ctx.Err()
	}
	size := min(limit, max(0, p.Rows-offset))
	ranks := groupRanks{plan: p}
	if len(p.order) > 0 {
		keep := min(p.Rows, offset) + size
		keys := (keep + 1) * len(p.sortReads)
		if err := p.meter.Reserve(16*int64(keep) + 40*int64(keys)); err != nil {
			return record.Result{}, err
		}
		ranks.hits = make([]groupRank, 0, keep)
		ranks.keys = make([]record.Value, keys)
	}
	if p.distinct {
		// Scanning is complete. Group keys now live in keyData, so reuse
		// the input index to deduplicate the projected tuples.
		clear(p.index.multi)
		p.index.missing = 0
	}
	out.Values = make([]any, 0, size*len(p.fields))
	for i := range p.Rows {
		if err := ctx.Err(); err != nil {
			return record.Result{}, err
		}
		include, err := p.include(i)
		switch {
		case err != nil:
			return record.Result{}, err
		case !include:
			continue
		case ranks.hits != nil:
			ranks.add()
			if p.err != nil {
				return record.Result{}, p.err
			}
		case offset > 0:
			offset--
		default:
			if err := p.emit(&out); err != nil {
				return record.Result{}, err
			}
			limit--
			if limit == 0 {
				return out, ctx.Err()
			}
		}
	}
	if len(ranks.hits) > offset {
		record.Sort(p.meter, ranks.hits, ranks.compare)
		for _, hit := range ranks.hits[offset:] {
			if err := ctx.Err(); err != nil {
				return record.Result{}, err
			}
			p.current = hit.group
			if err := p.emit(&out); err != nil {
				return record.Result{}, err
			}
		}
	}
	return out, ctx.Err()
}

// Finish ordered aggregates before HAVING and deduplicate only the groups
// that survive. Projection collations can differ from the grouping keys.
func (p *Plan) include(i int) (bool, error) {
	p.current = i
	if len(p.orders) > 0 {
		for j := range p.aggregates {
			a := &p.aggregates[j]
			if a.order == 0 {
				continue
			}
			state := &p.states[i*len(p.aggregates)+j]
			if err := state.flush(a, p.orders[a.order-1], p.meter); err != nil {
				return false, err
			}
		}
	}
	if p.having.Read != nil && p.having.Read() != true {
		return false, p.err
	}
	if !p.distinct {
		return true, p.err
	}
	buf := p.index.buf[:0]
	for j, f := range p.fields {
		buf = record.ScalarValue(f.Read()).AppendKey(buf, p.Collations.At(j) == expr.NoCase)
	}
	if p.err != nil {
		return false, p.err
	}
	index, fresh := p.index.insert(buf)
	if !fresh {
		return false, nil
	}
	return true, p.meter.Key(index+1, int64(32+len(buf)))
}

func (p *Plan) emit(out *record.Result) error {
	for _, f := range p.fields {
		out.Values = append(out.Values, f.Read())
	}
	if p.err != nil {
		return p.err
	}
	return p.meter.Retain(out.Values, len(p.fields))
}

// A rank pairs a group with its first computed sort key. When a group is
// evicted, the next candidate can overwrite its keys in place.
type groupRank struct {
	group, base int
}

type groupRanks struct {
	plan *Plan
	hits []groupRank
	keys []record.Value
	next int
}

func (r *groupRanks) add() {
	p := r.plan
	hit := groupRank{group: p.current, base: r.next}
	for i, read := range p.sortReads {
		r.keys[hit.base+i] = record.ScalarValue(read())
	}
	if len(r.hits) < cap(r.hits) {
		r.hits = append(r.hits, hit)
		r.next += len(p.sortReads)
		if len(r.hits) == cap(r.hits) && len(r.hits) < p.Rows {
			heap.Init(r.hits, r.worse)
		}
	} else if r.compare(hit, r.hits[0]) < 0 {
		r.next, r.hits[0] = r.hits[0].base, hit
		heap.Down(r.hits, 0, r.worse)
	}
}

func (r *groupRanks) compare(a, b groupRank) int {
	p := r.plan
	for _, term := range p.order {
		keys, x, y := p.keyData, a.group*len(p.keys), b.group*len(p.keys)
		if term.computed {
			keys, x, y = r.keys, a.base, b.base
		}
		if c := term.Compare(&keys[x+term.key], &keys[y+term.key]); c != 0 {
			return c
		}
	}
	return cmp.Compare(a.group, b.group)
}

func (r *groupRanks) worse(i, j int) bool { return r.compare(r.hits[i], r.hits[j]) > 0 }
