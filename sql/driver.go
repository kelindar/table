// Package sql registers the "table" database/sql driver for S3-backed tables.
package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/kelindar/table"
	engine "github.com/kelindar/table/internal/sql"
)

func init() { sql.Register("table", transport{}) }

// Open borrows store for the lifetime of the returned pool. Close the pool
// before closing store. Closing the pool never closes the borrowed store.
func Open(store *table.Store) *sql.DB {
	return sql.OpenDB(&connector{engine: &engine.Engine{Store: store}})
}

// OpenTable borrows a single table under its original name. The pool is
// read-only even for a live table. Pass a Table.Version view for stable reads.
func OpenTable(t *table.Table) *sql.DB {
	return sql.OpenDB(&connector{engine: &engine.Engine{Bound: t, Options: Options{ReadOnly: true}}})
}

// Options configures a pool. Zero values leave reads and writes unrestricted.
type Options = engine.Options

// Error carries a stable SQL failure code and unwraps to the original error.
type Error = engine.Error

// OpenWithOptions borrows store exactly like Open. Limits apply to SELECT.
func OpenWithOptions(store *table.Store, options Options) *sql.DB {
	return sql.OpenDB(&connector{engine: &engine.Engine{Store: store, Options: options}})
}

type transport struct{}

func (transport) OpenConnector(dsn string) (driver.Connector, error) {
	store, err := table.New(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{engine: &engine.Engine{Store: store}, owned: true}, nil
}

func (d transport) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return &conn{connector: c.(*connector), standalone: true}, nil
}

type connector struct {
	cache  statementCache[string, stmt]
	engine *engine.Engine
	owned  bool
}

func (c *connector) Driver() driver.Driver { return transport{} }
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.engine.Store == nil && c.engine.Bound == nil {
		return nil, errors.New("table: nil store")
	}
	return &conn{connector: c}, nil
}

func (c *connector) Close() error {
	if c.owned {
		return c.engine.Store.Close(context.Background())
	}
	return nil
}

type conn struct {
	connector  *connector
	standalone bool
}

func (c *conn) Close() error {
	if c.standalone {
		return c.connector.Close()
	}
	return nil
}
func (c *conn) Begin() (driver.Tx, error) { return nil, errors.New("table: transactions unsupported") }
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.connector.statement(query)
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s, err := c.connector.statement(query)
	if err != nil {
		return nil, err
	}
	return s.QueryContext(ctx, args)
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s, err := c.connector.statement(query)
	if err != nil {
		return nil, err
	}
	return s.ExecContext(ctx, args)
}

func (c *conn) CheckNamedValue(v *driver.NamedValue) error {
	if _, ok := v.Value.([]float32); ok {
		return nil
	}
	return driver.ErrSkip
}

type stmt struct {
	engine *engine.Engine
	*prepared
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return s.sql.NumInput() }
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), values(args))
}
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), values(args))
}
func values(args []driver.Value) []driver.NamedValue {
	v := make([]driver.NamedValue, len(args))
	for i, a := range args {
		v[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return v
}
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	r, err := s.sql.Run(ctx, s.engine, args, false)
	if err != nil {
		return nil, engine.Failure("execution", err)
	}
	return driver.RowsAffected(r.Affected), nil
}
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	r, err := s.sql.Run(ctx, s.engine, args, true)
	if err != nil {
		return nil, engine.Failure("execution", err)
	}
	rset := rows{
		columns: r.Columns, kinds: r.Kinds, values: r.Values,
		next: r.Next, release: r.Release, statement: &s.sql,
	}
	if r.Scanner != nil {
		return &directRows{rset, r.Scanner}, nil
	}
	return new(rset), nil
}
