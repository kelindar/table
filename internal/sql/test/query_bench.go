package test

import (
	"context"
	"database/sql"
	"testing"
)

// Consume all rows through database/sql on both sides. Fixture generation,
// preparing statements and comparing results happen outside the timer.
func (q query) operation(ctx context.Context, t testing.TB, db *sql.DB, stmt *sql.Stmt) func(int) {

	var dest []any
	return func(int) {
		if q.Restore != "" {
			if _, err := db.ExecContext(ctx, q.Restore); err != nil {
				t.Fatal(q.Restore, err)
			}
		}
		if q.Exec {
			result, err := db.ExecContext(ctx, q.SQL, q.Args...)
			if err != nil {
				t.Fatal(q.SQL, err)
			}
			if _, err = result.RowsAffected(); err != nil {
				t.Fatal(err)
			}
			return
		}
		var rows *sql.Rows
		var err error
		if stmt != nil {
			rows, err = stmt.QueryContext(ctx, q.Args...)
		} else {
			rows, err = db.QueryContext(ctx, q.SQL, q.Args...)
		}
		if err != nil {
			t.Fatal(q.SQL, err)
		}
		defer rows.Close()
		if dest == nil {
			cols, err := rows.Columns()
			if err != nil {
				t.Fatal(err)
			}
			dest = make([]any, len(cols))
			for i := range dest {
				dest[i] = new(any)
			}
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(q.SQL, err)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(q.SQL, err)
		}
	}
}
