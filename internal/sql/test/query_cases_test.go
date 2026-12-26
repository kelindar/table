package test

import (
	"bytes"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/kelindar/bench"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestSQLite(t *testing.T) {
	var suites []suite
	dec := yaml.NewDecoder(bytes.NewReader(fixtures))
	dec.KnownFields(true)
	require.NoError(t, dec.Decode(&suites))
	require.NotEmpty(t, suites)
	if *measureSQL {
		runBenchmarks(t, suites)
		return
	}
	runSuites(t, suites, nil)
}

func runSuites(t *testing.T, suites []suite, b *bench.B) {
	for _, s := range suites {
		if len(s.Seeds) == 0 {
			s.Seeds = []uint64{0}
		}
		for _, seed := range s.Seeds {
			t.Run(fmt.Sprintf("%s/%d", s.Name, seed), func(t *testing.T) {
				require.NotEmpty(t, s.Queries)
				db, ref := databases(t)
				rng := rand.New(rand.NewPCG(seed, 88))
				for _, q := range s.Setup {
					execBoth(t, db, ref, q.SQL, q.Args...)
				}
				s.populate(t, db, ref, rng)
				for i, q := range s.Queries {
					t.Run(fmt.Sprintf("%03d", i+1), func(t *testing.T) {
						require.NotEmpty(t, q.SQL)
						// An independent stream keeps a filtered case identical to a full run.
						gen := rand.New(rand.NewPCG(seed, uint64(i+1)))
						if q.Prepared > 0 || len(q.Bindings) > 0 {
							q.prepared(t, db, ref, gen, b)
							return
						}
						for j := range max(q.Repeat, 1) {
							test := q
							if q.Repeat > 0 {
								test.SQL = s.generate(gen, q.SQL)
							}
							t.Run(fmt.Sprint(j), func(t *testing.T) {
								test.check(t, db, ref)
								if b != nil {
									test.measure(t, b, db, ref, nil, nil)
								}
								if s.Verify != "" {
									compare(t, db, ref, s.Verify)
								}
							})
						}
					})
				}
			})
		}
	}
}

func (q query) check(t *testing.T, db, ref *sql.DB) {
	t.Helper()
	switch {
	case q.Exec:
		affected(t, db, ref, q.SQL, q.Args)
	case q.SQLite != "":
		actual, err := db.QueryContext(t.Context(), q.SQL, q.Args...)
		require.NoError(t, err, q.SQL)
		defer actual.Close()
		expected, err := ref.QueryContext(t.Context(), q.SQLite, q.Args...)
		require.NoError(t, err, q.SQLite)
		defer expected.Close()
		compareRows(t, actual, expected, q.SQL)
	default:
		compare(t, db, ref, q.SQL, q.Args...)
	}
}

func (s suite) populate(t *testing.T, db, ref *sql.DB, rng *rand.Rand) {
	t.Helper()
	if s.Data == "" {
		return
	}
	n := map[string]int{"samples": 96, "items": 56, "points": 240}[s.Data]
	require.Positive(t, n, s.Data)
	var full, missing []string
	for i := range n {
		switch {
		case s.Data == "points":
			full = append(full, fmt.Sprintf("(%d,%d)", i, (i*37)%89))
		case i%7 == 0:
			missing = append(missing, fmt.Sprintf("(%d)", i))
		default:
			words := []string{"A", "a", "b", "B", "cat", "bat", "aa", ""}
			if s.Data == "items" {
				words = []string{"A", "B", "C"}
			}
			full = append(full, fmt.Sprintf("(%d,'%s',%.1f)", i, words[rng.IntN(len(words))], float64(rng.IntN(15)-7)/2))
		}
	}
	execBoth(t, db, ref, s.Insert+strings.Join(full, ","))
	if len(missing) > 0 {
		execBoth(t, db, ref, s.Missing+strings.Join(missing, ","))
	}
}

func (q query) prepared(t *testing.T, db, ref *sql.DB, rng *rand.Rand, b *bench.B) {
	stmt, err := db.Prepare(q.SQL)
	require.NoError(t, err)
	defer stmt.Close()
	other, err := ref.Prepare(q.SQL)
	require.NoError(t, err)
	defer other.Close()
	require.Empty(t, q.Args)
	require.Empty(t, q.SQLite)
	if len(q.Bindings) > 0 {
		require.Zero(t, q.Prepared)
	}
	for i := range max(q.Prepared, len(q.Bindings)) {
		if q.Prepared > 0 {
			pattern := []string{"[ab]*", "*A", "?", "*", "c*"}[rng.IntN(5)]
			q.Args = []any{rng.IntN(96), pattern}
		} else {
			q.Args = q.Bindings[i]
		}
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Logf("args: %v", q.Args)
			comparePrepared(t, stmt, other, q.SQL, q.Args...)
			if b != nil {
				q.measure(t, b, db, ref, stmt, other)
			}
		})
	}
}

func affected(t *testing.T, db, ref *sql.DB, text string, args []any) {
	t.Helper()
	var counts [2]int64
	for i, d := range []*sql.DB{db, ref} {
		r, err := d.ExecContext(t.Context(), text, args...)
		require.NoError(t, err, text)
		counts[i], err = r.RowsAffected()
		require.NoError(t, err, text)
	}
	require.Equal(t, counts[1], counts[0], text)
}
