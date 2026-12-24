package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"time"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/function"
	"github.com/kelindar/table/internal/sql/limit"
	ast "github.com/rqlite/sql"
)

func (s *Statement) Run(ctx context.Context, e *Engine, args []driver.NamedValue, query bool) (Result, error) {
	_, selecting := s.Node.(*ast.SelectStatement)
	if s.Analyze && !selecting {
		return Result{}, Failure("read_only", errors.New("EXPLAIN ANALYZE requires SELECT"))
	}
	if e.Options.ReadOnly && !s.Explain && (s.Schema != nil || s.Node != nil && !selecting) {
		return Result{}, Failure("read_only", errors.New("read-only SQL connection"))
	}
	limits := e.Options
	limits.ReadOnly = false
	if !s.Analyze && ((!selecting && s.Show != "stats") || s.Explain || limits == (Options{})) {
		return s.run(ctx, e, args, query, nil)
	}
	m := &limit.Meter{Options: e.Options, Verbose: s.Verbose}
	start := time.Now()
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
		scanStart := time.Now()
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
		m.ScanTime = time.Since(scanStart)
	}
	report := Result{Columns: []string{"plan", "scanned", "matched", "returned", "elapsed_ns"}, Kinds: []string{"text", "integer", "integer", "integer", "integer"}, Values: []any{s.explainPlan().Values[0], int64(m.Scanned), int64(m.Matched), int64(m.Returned), time.Since(start).Nanoseconds()}}
	if s.Verbose {
		report.Columns = append(report.Columns, "groups", "sorted", "buffered_rows", "peak_buffered_bytes", "result_bytes", "scan_ns", "group_ns", "sort_ns")
		report.Values = append(report.Values, int64(m.Groups), int64(m.Sorted), int64(m.Buffered), m.Peak, m.Bytes, m.ScanTime.Nanoseconds(), m.GroupTime.Nanoseconds(), m.SortTime.Nanoseconds())
		for len(report.Kinds) < len(report.Columns) {
			report.Kinds = append(report.Kinds, "integer")
		}
	}
	return report, nil
}

func (s Statement) inspect(ctx context.Context, e *Engine) (Result, error) {
	switch s.Show {
	case "stats":
		return columnStats(ctx, e, s.Name)
	case "capabilities":
		return Result{Columns: []string{"feature", "supported"}, Kinds: []string{"text", "boolean"}, Values: []any{"single_table", true, "group_by", true, "ordered_aggregates", true, "vector_search", true, "json", true, "returning", true, "writes", !e.Options.ReadOnly, "joins", false, "transactions", false, "windows", false, "subqueries", false, "null_writes", false}}, nil
	case "functions", "signatures":
		out := Result{Columns: []string{"name", "kind"}}
		if s.Show == "signatures" {
			out.Columns = append(out.Columns, "signature", "returns")
		}
		add := func(f function.Signature, kind string) {
			out.Values = append(out.Values, f.Name, kind)
			if s.Show == "signatures" {
				out.Values = append(out.Values, f.Name+"("+f.Args+")", f.Returns)
			}
		}
		for f := range expr.ScalarFunctions() {
			add(f, "scalar")
		}
		for f := range aggregate.Functions() {
			add(f, "aggregate")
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

// Hits share immutable storage payloads. Charge the retained row reference
// and the comparison keys, independently of storage cache residency.
func (r *ranking) cost(h hit) int64 {
	size := int64(160)
	if m := r.multi; m != nil {
		for _, v := range m.keys[h.slot : h.slot+len(m.fields)] {
			size += 40 + int64(len(v.Text))
		}
	} else {
		size += limit.RowBytes([]any{h.key})
	}
	return size
}
