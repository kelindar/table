// Package window evaluates analytic functions over materialized input.
// Rows stay in input order. A shared permutation orders each specification.
package window

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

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
	dirs    []record.Direction
	parts   int
	spec    string
	reader  table.RowReader
}

func (w *Engine) compare(i, j, start, end int) int {
	width := len(w.dirs)
	for k := start; k < end; k++ {
		if c := w.dirs[k].Compare(w.keys[i*width+k], w.keys[j*width+k]); c != 0 {
			return c
		}
	}
	return 0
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
	width := w.parts + len(d.OrderingTerms)
	fields, err := w.fields(ctx, d, width)
	if err != nil {
		return err
	}
	if w.Meter != nil {
		if err := w.Meter.Reserve(int64(w.Size) * int64(8+40*width)); err != nil {
			return err
		}
	}
	w.ids = slices.Grow(w.ids[:0], w.Size)[:w.Size]
	w.keys = slices.Grow(w.keys[:0], w.Size*width)[:w.Size*width]
	for i := range w.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		*w.Current = i
		w.ids[i] = i
		for j, f := range fields {
			w.keys[i*width+j] = record.ReadValue(f, &w.reader)
		}
	}
	if width > 0 {
		w.sort(width)
	}
	return ctx.Err()
}

func (w *Engine) fields(ctx context.Context, d *ast.WindowDefinition, width int) ([]record.Expression, error) {
	fields := make([]record.Expression, width)
	w.dirs = make([]record.Direction, width)
	for i := range width {
		var x ast.Expr
		if i < w.parts {
			x = d.Partitions[i]
		} else {
			term := d.OrderingTerms[i-w.parts]
			x = term.X
			w.dirs[i] = record.Ordering(term)
		}
		x, fold, err := record.SortExpr(x)
		if err != nil {
			return nil, err
		}
		w.dirs[i].NoCase = fold
		fields[i], err = w.Binder.Expr(ctx, x)
		if err != nil {
			return nil, err
		}
		if fields[i].Kind == "vector" {
			return nil, fmt.Errorf("cannot order vectors")
		}
	}
	return fields, nil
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
	distance := w.Size
	if !unbounded {
		if x == nil {
			return 0, nil
		}
		n, err := w.offset(x)
		if err != nil {
			return 0, err
		}
		distance = n
	}
	if preceding {
		return -distance, nil
	}
	return distance, nil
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
	name, kind      string
	value, fallback record.Expression
	shift           int
	agg             *aggregate.Plan
	frame           frame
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
	case "lag", lead, firstValue, lastValue:
		return f.bindValue(ctx, c)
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

func (f *function) bindValue(ctx context.Context, c *ast.Call) error {
	arity := 3
	if f.name == firstValue || f.name == lastValue {
		arity = 1
	}
	if len(c.Args) == 0 || len(c.Args) > arity || c.Filter != nil || c.Star.IsValid() {
		return fmt.Errorf("invalid arguments to %s", f.name)
	}
	var err error
	f.value, err = f.Binder.Expr(ctx, c.Args[0])
	if err != nil {
		return err
	}
	f.kind = f.value.Kind
	if len(c.Args) == 1 {
		f.shift = 1
	} else {
		f.shift, err = f.offset(c.Args[1])
		if err != nil {
			return err
		}
	}
	if f.name == "lag" {
		f.shift = -f.shift
	}
	return f.bindFallback(ctx, c.Args)
}

func (f *function) bindFallback(ctx context.Context, args []ast.Expr) error {
	var err error
	if len(args) > 2 {
		f.fallback, err = f.Binder.Expr(ctx, args[2])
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
	if w.Meter != nil {
		if err = w.Meter.Reserve(16 * int64(w.Size)); err != nil {
			return out, err
		}
	}
	out.Kinds = []string{f.kind}
	out.Values = make([]any, w.Size)
	return out, f.evaluate(ctx, out.Values)
}

func (f *function) evaluate(ctx context.Context, dst []any) error {
	w := f.Engine
	for begin := 0; begin < w.Size; {
		end := begin + 1
		for end < w.Size && w.compare(w.ids[begin], w.ids[end], 0, w.parts) == 0 {
			end++
		}
		p := partition{function: f, begin: begin, end: end, peer: begin, left: -1}
		if err := p.fill(ctx, dst); err != nil {
			return err
		}
		begin = end
	}
	return nil
}

type partition struct {
	*function
	begin, end, peer, rank, dense int
	left, right                   int
	result                        any
}

func (p *partition) fill(ctx context.Context, dst []any) error {
	for i := p.begin; i < p.end; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i == p.peer {
			p.advance(i)
		}
		id := p.ids[i]
		v, err := p.at(ctx, i)
		if err != nil {
			return err
		}
		dst[id] = v
		if p.Meter != nil {
			if err := p.Meter.Reserve(limit.RowBytes(dst[id:id+1]) - 16); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *partition) at(ctx context.Context, i int) (any, error) {
	lo := min(p.end, max(p.begin, i+p.frame.start))
	hi := max(p.begin, min(p.end, i+p.frame.end+1))
	if p.frame.peers {
		hi = p.peer
	}
	j := i + p.shift
	switch p.name {
	case rowNumber:
		return int64(i - p.begin + 1), nil
	case "rank":
		return int64(p.rank), nil
	case denseRank:
		return int64(p.dense), nil
	case "lag", lead:
	case firstValue, lastValue:
		if lo >= hi {
			return nil, nil
		}
		j = lo
		if p.name == lastValue {
			j = hi - 1
		}
	default:
		return p.reduce(ctx, lo, hi)
	}
	return p.lookup(i, j), nil
}

func (p *partition) lookup(i, j int) any {
	if j >= p.begin && j < p.end {
		*p.Current = p.ids[j]
		return p.value.Value(&p.reader)
	}
	if p.fallback.Kind != "" {
		*p.Current = p.ids[i]
		return p.fallback.Value(&p.reader)
	}
	return nil
}

// Extend cumulative frames once per row. Equal peers share one result.
func (p *partition) reduce(ctx context.Context, lo, hi int) (any, error) {
	if lo == p.left && hi == p.right {
		return p.result, nil
	}
	if lo != p.left {
		p.agg.Reset()
		p.left, p.right = lo, lo
	}
	for j := p.right; j < hi; j++ {
		if j&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		*p.Current = p.ids[j]
		if err := p.agg.Add(&p.reader); err != nil {
			return nil, err
		}
	}
	p.right = max(lo, hi)
	p.result = p.agg.FrameValue()
	return p.result, nil
}

func (w *Engine) sort(width int) {
	start := time.Now()
	slices.SortStableFunc(w.ids, func(a, b int) int { return w.compare(a, b, 0, width) })
	if w.Meter != nil && w.Meter.Verbose {
		w.Meter.Sorted += w.Size
		w.Meter.SortTime += time.Since(start)
	}
}

func (p *partition) advance(i int) {
	p.dense++
	p.rank = i - p.begin + 1
	p.peer++
	for p.peer < p.end && p.compare(p.ids[i], p.ids[p.peer], p.parts, len(p.dirs)) == 0 {
		p.peer++
	}
}
