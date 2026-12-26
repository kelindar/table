// Package window evaluates analytic functions over materialized input.
// Rows stay in input order. A shared permutation orders each specification.
package window

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Engine borrows a binder and its row cursor for one input relation.
type Engine struct {
	Binder  aggregate.Binder
	Current *int
	Size    int
	Meter   *limit.Meter
	ids     []int
	keys    []record.Value
	fields  record.Order
	parts   int
	spec    string
	reader  table.RowReader
}

func (w *Engine) compare(i, j, start, end int) int {
	width := len(w.fields)
	return w.fields[start:end].Compare(w.keys, i*width+start, j*width+start)
}
func (w *Engine) order(ctx context.Context, d *ast.WindowDefinition) error {
	// Share ordering even when frame boundaries differ.
	key := *d
	key.Frame = nil
	spec := key.String()
	if w.ids != nil && w.spec == spec && !strings.Contains(spec, "?") {
		return nil
	}
	w.spec = spec
	w.parts = len(d.Partitions)
	fields, err := aggregate.SortFields(ctx, w.Binder, d.Partitions, d.OrderingTerms)
	if err != nil {
		return err
	}
	w.fields = fields
	width := len(fields)
	if err := w.Meter.Reserve(int64(w.Size) * int64(8+40*width)); err != nil {
		return err
	}
	w.ids = slices.Grow(w.ids[:0], w.Size)[:w.Size]
	w.keys = slices.Grow(w.keys[:0], w.Size*width)
	for i := range w.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		*w.Current = i
		w.ids[i] = i
		w.keys = w.fields.Append(w.keys, &w.reader)
		if w.Meter != nil {
			for _, key := range w.keys[i*width:] {
				if err := w.Meter.Reserve(int64(len(key.Text))); err != nil {
					return err
				}
			}
		}
	}
	if width > 0 {
		// Preserve input order for peers without changing their rank.
		record.Sort(w.Meter, w.ids, func(a, b int) int {
			return cmp.Or(w.compare(a, b, 0, width), cmp.Compare(a, b))
		})
	}
	return ctx.Err()
}

type frame struct {
	start, end int
	peers      bool
}

func (w *Engine) offset(x ast.Expr) (int, error) {
	v, err := w.Binder.Value(x)
	if err != nil {
		return 0, err
	}
	n, ok := v.(int64)
	if !ok || n < 0 {
		return 0, fmt.Errorf("expected nonnegative integer window offset")
	}
	return int(min(n, int64(w.Size)+1)), nil
}

func (w *Engine) frame(f *ast.FrameSpec) (frame, error) {
	switch {
	case f == nil:
		return frame{-w.Size, 0, true}, nil
	case !f.Rows.IsValid() || f.Exclude.IsValid():
		return frame{}, fmt.Errorf("expected ROWS frame without EXCLUDE")
	case f.FollowingX.IsValid() && !f.FollowingY.IsValid() || f.CurrentX.IsValid() && f.PrecedingY.IsValid():
		return frame{}, fmt.Errorf("invalid frame bounds")
	}
	start, err := w.bound(f.X, f.UnboundedX.IsValid(), f.PrecedingX.IsValid())
	if err != nil {
		return frame{}, err
	}
	end, err := w.bound(f.Y, f.UnboundedY.IsValid(), f.PrecedingY.IsValid())
	return frame{start, end, false}, err
}

func (w *Engine) bound(x ast.Expr, unbounded, preceding bool) (int, error) {
	var distance int
	var err error
	switch {
	case unbounded:
		distance = w.Size
	case x != nil:
		distance, err = w.offset(x)
	}
	if preceding {
		distance = -distance
	}
	return distance, err
}

const (
	lead       = "lead"
	firstValue = "first_value"
	lastValue  = "last_value"
	rowNumber  = "row_number"
	denseRank  = "dense_rank"
)

type function struct {
	*Engine
	partition
	name, kind      string
	value, fallback record.Expression
	shift           int
	agg             *aggregate.Plan
	frame           frame
	frameBytes      int64
}

func (f *function) bind(ctx context.Context, c *ast.Call) error {
	f.name = strings.ToLower(c.Name.Name)
	switch f.name {
	case "rank", denseRank, rowNumber:
		if len(c.Args) != 0 || c.Star.IsValid() || c.Filter != nil {
			return fmt.Errorf("%s takes no arguments", f.name)
		}
		f.kind = "integer"
		return nil
	case "lag", lead:
		return f.bindValue(ctx, c, 3)
	case firstValue, lastValue:
		return f.bindValue(ctx, c, 1)
	}
	if aggregate.Name(f.name) == "" {
		return fmt.Errorf("unsupported window function %q", f.name)
	}
	fn := *c
	fn.Over = nil
	n := &ast.SelectStatement{Columns: []*ast.ResultColumn{{Expr: &fn}}}
	p, err := aggregate.New(ctx, f.Binder, n, true)
	if err != nil {
		return err
	}
	f.agg = p
	f.kind = p.Kinds[0]
	return p.Bind(ctx, f.Binder, n)
}

func (f *function) bindValue(ctx context.Context, c *ast.Call, arity int) error {
	if len(c.Args) == 0 || len(c.Args) > arity || c.Filter != nil || c.Star.IsValid() {
		return fmt.Errorf("invalid arguments to %s", f.name)
	}
	var err error
	f.value, err = f.Binder.Expr(ctx, c.Args[0])
	if err != nil {
		return err
	}
	f.kind = f.value.Kind
	f.shift = 1
	if len(c.Args) > 1 {
		f.shift, err = f.offset(c.Args[1])
		if err != nil {
			return err
		}
	}
	if f.name == "lag" {
		f.shift = -f.shift
	}
	if len(c.Args) > 2 {
		f.fallback, err = f.Binder.Expr(ctx, c.Args[2])
		if f.fallback.Kind != f.kind && f.fallback.Kind != "null" {
			f.kind = "scalar"
		}
	}
	return err
}

// Eval returns a column indexed by original row number.
func (w *Engine) Eval(ctx context.Context, c *ast.Call, d *ast.WindowDefinition) (record.Result, error) {
	var out record.Result
	if d == nil || d.Base != nil || c.Schema != nil || c.Distinct.IsValid() {
		return out, fmt.Errorf("invalid window specification")
	}
	if err := w.order(ctx, d); err != nil {
		return out, err
	}
	fr, err := w.frame(d.Frame)
	if err != nil {
		return out, err
	}
	f := function{Engine: w, frame: fr}
	if err = f.bind(ctx, c); err != nil {
		return out, err
	}
	if err = w.Meter.Reserve(16 * int64(w.Size)); err != nil {
		return out, err
	}
	out.Kinds = []string{f.kind}
	out.Values = make([]any, w.Size)
	err = f.evaluate(ctx, out.Values)
	if f.Meter != nil {
		f.Meter.Memory -= f.frameBytes
	}
	return out, err
}

// Partition offsets refer to the shared ordering. Starting a partition
// resets both the peer ranks and the cumulative aggregate frame.
type partition struct {
	begin, end, peer, rank, dense int
	left, right                   int
	result                        any
}

// Consecutive equal keys form partitions on the PARTITION BY prefix
// and peer groups on the remaining ORDER BY fields.
func (w *Engine) groupEnd(i, limit, start, end int) int {
	if start == end {
		return limit
	}
	j := i + 1
	for j < limit && w.compare(w.ids[i], w.ids[j], start, end) == 0 {
		j++
	}
	return j
}

func (f *function) evaluate(ctx context.Context, dst []any) error {
	for i, id := range f.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i == f.end {
			f.partition = partition{begin: i, end: f.groupEnd(i, f.Size, 0, f.parts), peer: i, left: -1}
		}
		if i == f.peer {
			f.peer = f.groupEnd(i, f.end, f.parts, len(f.fields))
			f.rank = i - f.begin + 1
			f.dense++
		}
		v, err := f.at(ctx, i)
		if err != nil {
			return err
		}
		dst[id] = v
		if f.Meter != nil {
			if err := f.Meter.Reserve(limit.RowBytes(dst[id:id+1]) - 16); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *function) at(ctx context.Context, i int) (any, error) {
	lo := min(f.end, max(f.begin, i+f.frame.start))
	hi := max(f.begin, min(f.end, i+f.frame.end+1))
	if f.frame.peers {
		hi = f.peer
	}
	j := i + f.shift
	switch f.name {
	case rowNumber:
		return int64(i - f.begin + 1), nil
	case "rank":
		return int64(f.rank), nil
	case denseRank:
		return int64(f.dense), nil
	case "lag", lead:
	case firstValue, lastValue:
		if lo >= hi {
			return nil, nil
		}
		j = lo
		if f.name == lastValue {
			j = hi - 1
		}
	default:
		return f.reduce(ctx, lo, hi)
	}
	return f.lookup(i, j), nil
}

func (f *function) lookup(i, j int) any {
	if j >= f.begin && j < f.end {
		*f.Current = f.ids[j]
		return f.value.Value(&f.reader)
	}
	if f.fallback.Kind != "" {
		*f.Current = f.ids[i]
		return f.fallback.Value(&f.reader)
	}
	return nil
}

// Extend cumulative frames once per row. Equal peers share one result.
func (f *function) reduce(ctx context.Context, lo, hi int) (any, error) {
	if lo == f.left && hi == f.right {
		return f.result, nil
	}
	// Only the current aggregate frame is live. Retain the charges for
	// result cells and shared sort keys across frame resets.
	var before int64
	if f.Meter != nil {
		before = f.Meter.Memory - f.frameBytes
	}
	if lo != f.left {
		f.agg.Reset()
		if f.Meter != nil {
			f.Meter.Memory = before
			if err := f.agg.Init(f.Meter); err != nil {
				return nil, err
			}
		}
		f.left, f.right = lo, lo
	}
	for j := f.right; j < hi; j++ {
		if j&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		*f.Current = f.ids[j]
		if err := f.agg.Add(&f.reader); err != nil {
			return nil, err
		}
	}
	if f.Meter != nil {
		f.frameBytes = f.Meter.Memory - before
	}
	f.right = max(lo, hi)
	f.result = f.agg.FrameValue()
	return f.result, nil
}
