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

// Bucket supplies an existing client and bucket, borrowed by the Store.
// A nil bucket uses New's location and AWS credentials instead.
func Bucket(bucket *s3.Bucket) Option {
	return func(o *options) { o.Bucket = bucket }
}

// FlushInterval sets the maximum time queued writes wait before upload.
// Default 10ms.
func FlushInterval(interval time.Duration) Option {
	return func(o *options) { o.FlushInterval = interval }
}

// WALDir enables a local write-ahead log in dir. Reuse the directory across
// restarts for local recovery. An empty path disables the log. Default disabled.
func WALDir(dir string) Option {
	return func(o *options) { o.WALDir = dir }
}

// MaxBatchBytes caps each encoded segment. Default 1 MiB.
func MaxBatchBytes(bytes int64) Option {
	return func(o *options) { o.MaxBatchBytes = bytes }
}

// MaxPendingWrites caps one table's unresolved writes. Default 4096.
func MaxPendingWrites(writes int) Option {
	return func(o *options) { o.MaxPendingWrites = writes }
}

// MaxPendingBytes caps one table's unresolved bytes. Default 64 MiB.
func MaxPendingBytes(bytes int64) Option {
	return func(o *options) { o.MaxPendingBytes = bytes }
}

// MaxStorePendingWrites caps unresolved writes across the store.
// Default 16384.
func MaxStorePendingWrites(writes int) Option {
	return func(o *options) { o.MaxStorePendingWrites = writes }
}

// MaxStorePendingBytes caps unresolved bytes across the store.
// Default 256 MiB.
func MaxStorePendingBytes(bytes int64) Option {
	return func(o *options) { o.MaxStorePendingBytes = bytes }
}

// MaxValueBytes caps each text or select value. Default 1 MiB.
func MaxValueBytes(bytes int) Option {
	return func(o *options) { o.MaxValueBytes = bytes }
}

// MaxObjectBytes caps encoded objects and reads. Default 64 MiB.
// Decoded rows are bounded by the schema and MaxValueBytes instead.
func MaxObjectBytes(bytes int64) Option {
	return func(o *options) { o.MaxObjectBytes = bytes }
}

// RefreshInterval controls background refresh and idle hibernation.
// Default 5s.
func RefreshInterval(interval time.Duration) Option {
	return func(o *options) { o.RefreshInterval = interval }
}

func (o options) withDefaults() (options, error) {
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
