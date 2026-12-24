package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/kelindar/table/internal/expr"
	ast "github.com/rqlite/sql"
)

// Options applies to a pool. Nonpositive limits are disabled. Limits apply
// to SELECT, including EXPLAIN ANALYZE. They never truncate a result.
type Options struct {
	ReadOnly        bool
	MaxScannedRows  int
	MaxResultRows   int
	MaxBufferedRows int
	MaxResultBytes  int64
}

// Error identifies the failure stage and preserves the underlying cause.
type Error struct {
	Code string
	Err  error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

func Failure(code string, err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	var known *Error
	if errors.As(err, &known) {
		return err
	}
	return &Error{code, err}
}

type meter struct {
	options                    Options
	scanned, matched, returned int
	bytes                      int64
}

func (m *meter) scan() error {
	m.scanned++
	if n := m.options.MaxScannedRows; n > 0 && m.scanned > n {
		return Failure("limit", fmt.Errorf("scan exceeds %d rows", n))
	}
	return nil
}
func (m *meter) buffer(rows int) error {
	if n := m.options.MaxBufferedRows; n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("buffer exceeds %d rows", n))
	}
	return nil
}

func measure[T any](m *meter, row []T) error {
	m.returned++
	if n := m.options.MaxResultRows; n > 0 && m.returned > n {
		return Failure("limit", fmt.Errorf("result exceeds %d rows", n))
	}
	if n := m.options.MaxResultBytes; n > 0 {
		for _, item := range row {
			switch v := any(item).(type) {
			case nil:
			case string:
				m.bytes += int64(len(v))
			case []byte:
				m.bytes += int64(len(v))
			case []float32:
				m.bytes += int64(len(v)) * 4
			default:
				m.bytes += 8
			}
		}
		if m.bytes > n {
			return Failure("limit", fmt.Errorf("result exceeds %d bytes", n))
		}
	}
	return nil
}

func (s *Statement) Run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool) (Result, error) {
	_, selecting := s.node.(*ast.SelectStatement)
	if s.analyze && !selecting {
		return Result{}, Failure("read_only", errors.New("EXPLAIN ANALYZE requires SELECT"))
	}
	if e.Options.ReadOnly && !s.explain && (s.schema != nil || s.node != nil && !selecting) {
		return Result{}, Failure("read_only", errors.New("read-only SQL connection"))
	}
	limits := e.Options
	limits.ReadOnly = false
	if !s.analyze && (!selecting || s.explain || limits == (Options{})) {
		return s.run(ctx, e, args, query, nil)
	}
	m := &meter{options: e.Options}
	start := time.Now()
	out, err := s.run(ctx, e, args, query, m)
	if err != nil {
		return Result{}, err
	}
	if out.Next == nil {
		for row := out.Values; len(row) > 0; row = row[len(out.Columns):] {
			if err := measure(m, row[:len(out.Columns)]); err != nil {
				return Result{}, err
			}
		}
	}
	if !s.analyze {
		return out, nil
	}
	if out.Release != nil {
		defer out.Release()
	}
	if out.Next != nil {
		row := make([]driver.Value, len(out.Columns))
		for {
			err := out.Next(row)
			if err == io.EOF {
				break
			}
			if err != nil {
				return Result{}, err
			}
		}
	}
	return Result{Columns: []string{"plan", "scanned", "matched", "returned", "elapsed_ns"}, Kinds: []string{"text", "integer", "integer", "integer", "integer"}, Values: []any{s.explainPlan().Values[0], int64(m.scanned), int64(m.matched), int64(m.returned), time.Since(start).Nanoseconds()}}, nil
}

func (s Statement) inspect(ctx context.Context, e *Engine) (Result, error) {
	if s.show == "functions" {
		out := Result{Columns: []string{"name", "kind"}}
		for _, name := range strings.Fields(expr.Functions) {
			out.Values = append(out.Values, name, "scalar")
		}
		for _, name := range strings.Fields(aggregates) {
			out.Values = append(out.Values, name, "aggregate")
		}
		return out, nil
	}
	ids, err := e.Store.Tables(ctx)
	if err != nil {
		return Result{}, err
	}
	out := Result{Columns: []string{"table", "rows", "records", "pending_writes", "pending_bytes"}, Kinds: []string{"text", "integer", "integer", "integer", "integer"}}
	for _, id := range ids {
		t, err := e.Store.Open(ctx, id, nil)
		if err != nil {
			return Result{}, err
		}
		n, err := t.Count(ctx)
		if err != nil {
			return Result{}, err
		}
		stats := t.Stats()
		out.Values = append(out.Values, id, int64(n), int64(stats.Rows), int64(stats.PendingWrites), int64(stats.PendingBytes))
	}
	return out, nil
}

const aggregates = "avg bool_and bool_or count count_if median percentile percentile_cont stddev stddev_pop stddev_samp variance var_pop var_samp group_concat json_group_array json_group_object max min sum"
