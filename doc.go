// Package table provides multi-writer tables backed by an S3 bucket.
//
// New accepts an s3://bucket/prefix location and resolves AWS credentials.
// Bucket supplies an existing bucket for custom connections. Schema
// maps field IDs to their types.
//
// A Store keeps a local view and uploads immutable mutation segments. Accepted
// writes are visible locally; Receipt.Wait waits for S3 durability. WALDir
// enables local recovery of accepted writes that have not reached S3.
//
// Background maintenance refreshes active tables. Concurrent edits to different
// fields merge; conflicts on one field use timestamp ordering. Read returns a
// retained snapshot. Each borrows rows while holding the table read lock, so its
// loop body must not call table or store operations. Row.Clone returns an
// independent snapshot for retention or mutation.
package table
