// Package table provides multi-writer tables backed by an S3 bucket.
//
// New accepts an s3://bucket/prefix location and resolves AWS credentials.
// WithBucket supplies an existing bucket for custom connections. Schema
// maps field IDs to their types.
//
// Open opens or creates a table. A non-nil schema creates a missing table and
// must match the field IDs and types of an existing table. Pass nil to open an
// existing table without a schema; Open returns ErrNotFound if it is missing.
// Open borrows the schema for the call and copies it when creating a table.
//
// A Store keeps a local view and uploads immutable mutation segments. Accepted
// writes are visible locally. Receipt.Wait reports admission errors and waits
// for S3 durability using the context passed to the mutation. Canceling a wait
// leaves admitted uploads running; Store.Sync drains with its own context. WithWAL
// enables local recovery of accepted writes that have not reached S3.
// WithoutWAL disables a WAL enabled by an earlier option.
//
// Background maintenance refreshes active tables. Concurrent edits to different
// fields merge; conflicts on one field use timestamp ordering. Read returns an
// owned snapshot; missing or deleted rows return ErrNotFound and a zero Row. Use
// IsNotFound to distinguish absence from other read failures. Each borrows rows
// while holding the table read lock, so its loop body must not call table or
// store operations. Row.Clone returns an independent snapshot for retention or
// mutation.
package table
