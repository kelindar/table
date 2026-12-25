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
// Accepted writes are visible locally and upload automatically. By default,
// the store batches writes for 10 ms and polls active tables every 5 seconds.
// [Receipt.Wait] waits for one write using the mutation context. Canceling the
// wait leaves admitted uploads running. [Store.Flush] waits for pending writes
// across the store. [Table.Refresh] pulls changes from S3 into one table.
// The store handles checkpointing and pruning automatically.
// WithWAL enables local recovery of accepted writes that have not reached S3.
// WithoutWAL disables a WAL enabled by an earlier option.
//
// Concurrent edits to different fields merge. Conflicts on one field use
// timestamp ordering. Read returns an owned snapshot. Missing or deleted
// rows return ErrNotFound and a zero Row. Use
// IsNotFound to distinguish absence from other read failures. Each borrows rows
// while holding the table read lock, so its loop body must not call table or
// store operations. Row.Clone returns an independent snapshot for retention or
// mutation.
package table
