package table

import (
	"cmp"
	"errors"
	"time"

	"github.com/kelindar/s3"
)

// Option configures a store. New applies options in order, so the last value
// wins. Numeric zero values use the documented defaults.
// Options can be reused across stores; New does not retain the option slice.
type Option func(*options)

type options struct {
	Bucket                *s3.Bucket
	FlushInterval         time.Duration
	WALDir                string
	MaxBatchBytes         int64
	MaxPendingWrites      int
	MaxPendingBytes       int64
	MaxStorePendingWrites int
	MaxStorePendingBytes  int64
	MaxValueBytes         int
	MaxObjectBytes        int64
	RefreshInterval       time.Duration
}

// WithBucket supplies an existing client and bucket, borrowed by the Store.
// A nil bucket uses New's location and AWS credentials instead.
func WithBucket(bucket *s3.Bucket) Option {
	return func(o *options) { o.Bucket = bucket }
}

// WithFlushInterval sets the delay before queued writes are eligible for upload.
// Full batches flush earlier; backlog and retries can delay durability. Default 10ms.
func WithFlushInterval(interval time.Duration) Option {
	return func(o *options) { o.FlushInterval = interval }
}

// WithWAL enables a local write-ahead log in dir. Reuse the directory across
// restarts for local recovery. An empty path disables the log. Default disabled.
func WithWAL(dir string) Option {
	return func(o *options) { o.WALDir = dir }
}

// WithoutWAL disables the local write-ahead log, including a prior WithWAL option.
func WithoutWAL() Option {
	return WithWAL("")
}

// WithMaxBatchBytes caps each encoded segment. Default 1 MiB.
func WithMaxBatchBytes(bytes int64) Option {
	return func(o *options) { o.MaxBatchBytes = bytes }
}

// WithPending caps one table's unresolved writes and bytes.
// With WAL enabled, the byte limit also caps retained WAL payloads.
// Defaults 4096 writes and 64 MiB. Each zero selects its default.
// A later WithPending replaces both limits.
func WithPending(writes int, bytes int64) Option {
	return func(o *options) {
		o.MaxPendingWrites, o.MaxPendingBytes = writes, bytes
	}
}

// WithStorePending caps unresolved writes and bytes across the store.
// Defaults 16384 writes and 256 MiB. Each zero selects its default.
// A later WithStorePending replaces both limits.
func WithStorePending(writes int, bytes int64) Option {
	return func(o *options) {
		o.MaxStorePendingWrites, o.MaxStorePendingBytes = writes, bytes
	}
}

// WithMaxValueBytes caps each text or base64-encoded vector value. Default 1 MiB.
func WithMaxValueBytes(bytes int) Option {
	return func(o *options) { o.MaxValueBytes = bytes }
}

// WithMaxObjectBytes caps encoded objects and reads. Default 64 MiB.
// Decoded rows are bounded by the schema and WithMaxValueBytes instead.
func WithMaxObjectBytes(bytes int64) Option {
	return func(o *options) { o.MaxObjectBytes = bytes }
}

// WithRefreshInterval sets the active polling interval (default 5s).
// Unused, unchanged tables back off to four intervals and hibernate after
// twelve idle intervals. Table.Refresh bypasses the delay.
func WithRefreshInterval(interval time.Duration) Option {
	return func(o *options) { o.RefreshInterval = interval }
}

func (o options) defaults() (options, error) {
	if o.FlushInterval < 0 || o.MaxBatchBytes < 0 || o.MaxPendingWrites < 0 || o.MaxPendingBytes < 0 || o.MaxStorePendingWrites < 0 || o.MaxStorePendingBytes < 0 || o.MaxValueBytes < 0 || o.MaxObjectBytes < 0 || o.RefreshInterval < 0 {
		return options{}, errors.New("table: options must not be negative")
	}

	o.FlushInterval = cmp.Or(o.FlushInterval, batchWindow)
	o.MaxBatchBytes = cmp.Or(o.MaxBatchBytes, 1<<20)
	o.MaxPendingWrites = cmp.Or(o.MaxPendingWrites, maxPending)
	o.MaxPendingBytes = cmp.Or(o.MaxPendingBytes, defaultMaxObjectBytes)
	o.MaxStorePendingWrites = cmp.Or(o.MaxStorePendingWrites, maxPending*maxUploads)
	o.MaxStorePendingBytes = cmp.Or(o.MaxStorePendingBytes, 256<<20)
	o.MaxValueBytes = cmp.Or(o.MaxValueBytes, 1<<20)
	o.MaxObjectBytes = cmp.Or(o.MaxObjectBytes, defaultMaxObjectBytes)
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefreshInterval)
	return o, nil
}
