// Package test compares Table SQL against an isolated, in-memory SQLite database.
package test

import (
	"database/sql"

	_ "modernc.org/sqlite"
)

func reference() (*sql.DB, error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err == nil {
		db.SetMaxOpenConns(1)
	}
	return db, err
}
