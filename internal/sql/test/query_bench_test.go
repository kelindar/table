package test

import (
	"database/sql"
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/bench"
)

var (
	measureSQL = flag.Bool("sqlbench", false, "time each checked query against SQLite")
	samples    = flag.Int("sqlsamples", 10, "samples per engine")
	duration   = flag.Duration("sqltime", time.Millisecond, "minimum time per sample")
	prefix     = flag.String("sqlfilter", "", "benchmark name prefix, e.g. stages/183/002")
	baseline   = flag.String("sqlfile", "", "optional path for kelindar/bench saved timings")
)

func runBenchmarks(t *testing.T, suites []suite) {
	opts := []bench.Option{bench.WithReference(), bench.WithSamples(*samples), bench.WithDuration(*duration), bench.WithBootstrap(2000), bench.WithFilter(*prefix)}
	if *baseline == "" {
		opts = append(opts, bench.WithDryRun(), bench.WithFile(t.TempDir()+"/results.gob"))
	} else {
		opts = append(opts, bench.WithFile(*baseline))
	}
	bench.Run(func(b *bench.B) { runSuites(t, suites, b) }, opts...)
}

func (q query) measure(t *testing.T, b *bench.B, db, ref *sql.DB, stmt, other *sql.Stmt) {
	name := strings.TrimPrefix(t.Name(), "TestSQLite/")
	if !strings.HasPrefix(name, *prefix) {
		return
	}
	if q.Restore != "" {
		// check has applied the write once. Each measured operation restores
		// that same post-write state, then repeats the statement.
		name += "/cycle"
	}
	t.Logf("%s: %s %v", name, q.SQL, q.Args)
	reference := q
	if q.SQLite != "" {
		reference.SQL = q.SQLite
	}
	b.Run(name, q.operation(t.Context(), t, db, stmt), reference.operation(t.Context(), t, ref, other))
}
