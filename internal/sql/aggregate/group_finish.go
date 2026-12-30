package aggregate

import (
	"cmp"
	"context"
	"slices"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
)

func (p *Plan) Finish(ctx context.Context, out record.Result, offset, limit int) (record.Result, error) {
	if p.block != nil {
		p.flushExtrema()
	}
	if limit == 0 {
		return out, ctx.Err()
	}
	size := min(limit, max(0, p.Rows-offset))
	top := &p.ranks
	if len(p.order) > 0 {
		keep := min(p.Rows, offset) + size
		keys := (keep + 1) * len(p.sortReads)
		if err := p.meter.Reserve(16*int64(keep) + 40*int64(keys)); err != nil {
			return record.Result{}, err
		}
		top.Ranks = slices.Grow(top.Ranks[:0], keep)
		top.Limit, top.Next = keep, groupRank{}
		if keep == p.Rows {
			top.Limit++ // Sort once when every group fits.
		}
		p.sortKeys = slices.Grow(p.sortKeys[:0], keys)[:keys]
	}
	if p.distinct {
		// Scanning is complete. Group keys now live in keyData, so reuse
		// the input index to deduplicate the projected tuples.
		clear(p.index.multi)
		p.index.missing = 0
	}
	out.Values = slices.Grow(out.Values[:0], size*len(p.fields))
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
		case len(p.order) > 0:
			p.rank()
			err = p.err
		case offset > 0:
			offset--
		default:
			err = p.emit(&out)
			limit--
		}
		if err != nil {
			return record.Result{}, err
		}
		if limit == 0 {
			return out, ctx.Err()
		}
	}
	for _, hit := range top.Page(p.meter, offset, limit, p.compare) {
		if err := ctx.Err(); err != nil {
			return record.Result{}, err
		}
		p.current = hit.group
		if err := p.emit(&out); err != nil {
			return record.Result{}, err
		}
	}
	return out, ctx.Err()
}

// Finish ordered aggregates before HAVING and deduplicate only the groups
// that survive. Projection collations can differ from the grouping keys.
func (p *Plan) include(i int) (bool, error) {
	p.current = i
	for _, order := range p.orders {
		state := &p.states[i*len(p.aggregates)+order.slot]
		if err := state.flush(&p.aggregates[order.slot], order.keys, p.meter); err != nil {
			return false, err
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
	index, fresh := p.insert(buf, nil)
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

func (p *Plan) rank() {
	r := &p.ranks
	r.Next.group = p.current
	for i, read := range p.sortReads {
		p.sortKeys[r.Next.base+i] = record.ScalarValue(read())
	}
	if len(r.Ranks) < r.Limit || p.compare(r.Next, r.Ranks[0]) < 0 {
		r.Push(groupRank{base: r.Next.base + len(p.sortReads)}, p.compare)
	}
}

func (p *Plan) compare(a, b groupRank) int {
	for _, term := range p.order {
		keys, x, y := p.keyData, a.group*len(p.keys), b.group*len(p.keys)
		if term.computed {
			keys, x, y = p.sortKeys, a.base, b.base
		}
		if c := term.Compare(&keys[x+term.key], &keys[y+term.key]); c != 0 {
			return c
		}
	}
	return cmp.Compare(a.group, b.group)
}
