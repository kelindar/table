package table

import (
	"context"
	"iter"
	"math/bits"

	blocks "github.com/kelindar/table/internal/column"
)

// Each iterates visible rows in unspecified order without allocating a snapshot.
// Each row is borrowed and valid only during the range body. The iterator holds
// the table read lock while the body runs; keep it short and do not call table
// or store operations there. Use Row.Clone to retain a row. Cancellation or a
// failed load yields one zero Row with an error, then stops. After Store.Close
// starts, loaded tables remain scannable; sleeping tables yield ErrClosed.
// Breaking the loop stops without an error.
func (t *Table) Each(ctx context.Context) iter.Seq2[Row, error] {
	return t.each(ctx, "", 0)
}

// Boolean Find intersects the matching slots with visibility. Pending
// rows still go through the ordinary match predicate.
func (t *Table) each(ctx context.Context, field string, bit int) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
			yield(Row{}, err)
			return
		}
		defer t.mu.RUnlock()
		if len(t.records) == 0 {
			return
		}
		row := t.row("", nil)
		complete := t.visitRows(field, bit, func(id string, base *blocks.Ref, payload []byte) bool {
			if err := ctx.Err(); err != nil {
				yield(Row{}, err)
				return false
			}
			row.id, row.base, row.payload = id, base, payload
			return yield(row, nil)
		})
		if err := ctx.Err(); complete && err != nil {
			yield(Row{}, err)
		}
	}
}

func (t *Table) visitRows(field string, bit int, visit func(string, *blocks.Ref, []byte) bool) bool {
	if t.columns.delta == nil {
		for id, r := range t.records {
			if r.Exists && !visit(id, r.Base, r.Payload) {
				return false
			}
		}
		return true
	}
	for b, p := range t.columns.pages {
		if !p.scan(b, field, bit, visit) {
			return false
		}
	}
	for id := range t.columns.delta {
		r := t.records[id]
		if r.Exists && !visit(id, r.Base, r.Payload) {
			return false
		}
	}
	return true
}

func (p *liveBlock) scan(b *blocks.Block, field string, bit int, visit func(string, *blocks.Ref, []byte) bool) bool {
	matches := p.visible
	if field != "" {
		masks := b.Bools[field]
		if masks == nil {
			return true
		}
		matches = masks[bit]
	}
	for word := range min(len(p.visible), len(matches)) {
		for mask := p.visible[word] & matches[word]; mask != 0; mask &= mask - 1 {
			ref := p.slots[word*64+bits.TrailingZeros64(mask)]
			if !visit(ref.ID, ref, nil) {
				return false
			}
		}
	}
	return true
}
