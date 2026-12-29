package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

func (s *Statement) Run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool) (Result, error) {
	_, selecting := s.Node.(*ast.SelectStatement)
	if s.Analyze && !selecting {
		return Result{}, Failure("read_only", errors.New("EXPLAIN ANALYZE requires SELECT"))
	}
	if e.Options.ReadOnly && !s.Explain && !s.Validate && (s.Schema != nil || s.Node != nil && !selecting) {
		if e.Bound != nil {
			return Result{}, Failure("read_only", table.ErrReadOnly)
		}
		return Result{}, Failure("read_only", errors.New("read-only SQL connection"))
	}
	// Parsing and write limits do not require per-row accounting on reads.
	o := &e.Options
	metered := max(o.MaxScannedRows, o.MaxBufferedRows, o.MaxGroups, o.MaxResultRows) > 0 ||
		max(o.MaxBufferedBytes, o.MaxResultBytes) > 0
	if !s.Analyze && ((!selecting && s.Show != "stats") || s.Explain || !metered) {
		return s.run(ctx, e, args, query, nil)
	}
	m := &limit.Meter{Options: e.Options, Verbose: s.Verbose, Observe: s.Analyze && !metered}
	var start time.Time
	if s.Analyze {
		start = time.Now()
	}
	out, err := s.run(ctx, e, args, query, m)
	if err != nil {
		return Result{}, err
	}
	if out.Next == nil {
		for row := out.Values; len(row) > 0; row = row[len(out.Columns):] {
			if err := limit.Measure(m, row[:len(out.Columns)]); err != nil {
				return Result{}, err
			}
		}
	}
	if !s.Analyze {
		return out, nil
	}
	if out.Release != nil {
		defer out.Release()
	}
	if out.Next != nil {
		scanStart := m.Start()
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
		if !scanStart.IsZero() {
			m.ScanTime += time.Since(scanStart)
		}
	}
	plan := s.explainPlan().Values[0]
	if m.Index != "" {
		plan = "SEARCH " + s.Name + " USING ORDERED INDEX (" + m.Index + ")"
	}
	report := Result{Columns: []string{planColumn, "scanned", "matched", "returned", "elapsed_ns"}, Kinds: []string{kindText, kindInteger, kindInteger, kindInteger, kindInteger}, Values: []any{plan, int64(m.Scanned), int64(m.Matched), int64(m.Returned), time.Since(start).Nanoseconds()}}
	if s.Verbose {
		report.Columns = append(report.Columns, "groups", "sorted", "buffered_rows", "peak_buffered_bytes", "result_bytes", "scan_ns", "group_ns", "sort_ns")
		report.Values = append(report.Values, int64(m.Groups), int64(m.Sorted), int64(m.Buffered), m.Peak, m.Bytes, m.ScanTime.Nanoseconds(), m.GroupTime.Nanoseconds(), m.SortTime.Nanoseconds())
		for len(report.Kinds) < len(report.Columns) {
			report.Kinds = append(report.Kinds, kindInteger)
		}
	}
	return report, nil
}

func (s Statement) inspect(ctx context.Context, e *Engine) (Result, error) {
	switch s.Show {
	case "stats":
		return columnStats(ctx, e, s.Name)
	case "capabilities":
		return Result{Columns: []string{"feature", "supported"}, Kinds: []string{kindText, kindBool}, Values: []any{"single_table", true, "group_by", true, "ordered_aggregates", true, "vector_search", true, kindJSON, true, "returning", true, "writes", !e.Options.ReadOnly, "joins", false, "transactions", false, "windows", true, "subqueries", true, "cte", true, "compound", true, "qualify", true, "null_writes", false}}, nil
	case functionsTable, signatures:
		return functionCatalog(s.Show == signatures), nil
	}
	ids, err := e.tables(ctx)
	if err != nil {
		return Result{}, err
	}
	out := Result{Columns: []string{tableColumn, "rows", "records", "pending_writes", "pending_bytes"}, Kinds: []string{kindText, kindInteger, kindInteger, kindInteger, kindInteger}}
	for _, id := range ids {
		t, err := e.open(ctx, id, nil)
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

// Hits share immutable storage payloads. Charge the retained row reference
// and the comparison keys, independently of storage cache residency.
func (r *ranking) reserve(meter *limit.Meter, slot int) error {
	if meter == nil {
		return nil
	}
	if len(r.Ranks) == r.Limit {
		return meter.Reserve(r.cost(slot) - r.cost(r.Ranks[0]))
	}
	if err := meter.Reserve(r.cost(slot)); err != nil {
		return err
	}
	return meter.Buffer(len(r.Ranks) + 1)
}

func (r *ranking) cost(slot int) int64 {
	width := len(r.terms)
	keys := r.keys[slot*width : slot*width+width]
	size := 176 + int64(len(keys[0].Text))
	if width == 1 {
		return size
	}
	return size + 24 + record.KeyBytes(keys[1:])
}
