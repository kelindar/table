package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kelindar/s3"
)

const (
	batchWindow            = 100 * time.Millisecond
	maxPending             = 4096
	maxUploads             = 4
	uploadBacklog          = 256 // Absorb multi-table Flush bursts without scheduling a retry per table.
	defaultMaxObjectBytes  = 64 << 20
	storageAttemptTimeout  = 5 * time.Second
	defaultRefreshInterval = 5 * time.Second
	checkpointSegmentLimit = 64
	idleIntervals          = 12
)

// Option configures a store. New applies options in order, so the last value
// wins. Numeric zero values use the documented defaults.
// Options can be reused across stores; New does not retain the option slice.
type Option func(*options)

type options struct {
	Bucket                *s3.Bucket
	Embedder              Embedder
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
	fixedRefresh          bool
}

// Embedder converts text into a vector using the model that produced the
// stored vectors. Implementations must support concurrent calls and return
// an owned slice. The store does not close the embedder.
type Embedder interface {
	EmbedText(context.Context, string) ([]float32, error)
}

// WithEmbedder enables text queries on vector fields and string Set calls
// inside Insert and Write. Nil disables embedding. Raw vectors always work.
func WithEmbedder(model Embedder) Option {
	return func(o *options) { o.Embedder = model }
}

func embedText(ctx context.Context, model Embedder, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if model == nil {
		return nil, fmt.Errorf("%w: text query on a vector field requires WithEmbedder", ErrInvalidValue)
	}
	v, err := model.EmbedText(ctx, text)
	if err != nil {
		return nil, fmt.Errorf("table: embed text: %w", err)
	}
	return v, ctx.Err()
}

// WithBucket supplies an existing client and bucket, borrowed by the Store.
// A nil bucket uses New's location and AWS credentials instead.
func WithBucket(bucket *s3.Bucket) Option {
	return func(o *options) { o.Bucket = bucket }
}

// WithFlushInterval sets how long the store batches writes before uploading
// automatically. The default is 100 ms. Full batches and [Store.Flush] can
// trigger earlier uploads. Backlogs and retries can delay completion.
func WithFlushInterval(interval time.Duration) Option {
	return func(o *options) { o.FlushInterval = interval }
}

// WithWAL enables a local write-ahead log in dir. Reuse the directory across
// restarts with the same endpoint, bucket, prefix and table name. Drain logs
// from older releases before upgrading. An empty path disables the log.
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
// If a pending record exceeds a reduced limit, Open returns ErrTooLarge.
// Raise the limit and reopen to recover the unchanged log.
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

// WithMaxValueBytes caps each text, compact JSON, BLOB or packed vector value. Default 1 MiB.
func WithMaxValueBytes(bytes int) Option {
	return func(o *options) { o.MaxValueBytes = bytes }
}

// WithMaxObjectBytes caps encoded objects and reads. Default 64 MiB.
// Decoded rows are bounded by the schema and WithMaxValueBytes instead.
func WithMaxObjectBytes(bytes int64) Option {
	return func(o *options) { o.MaxObjectBytes = bytes }
}

// WithRefreshInterval sets a fixed polling interval for resident tables.
// Zero restores adaptive polling (5 seconds to 5 minutes). Busy tables may
// skip polls. Idle tables hibernate after twelve base intervals.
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
	o.fixedRefresh = o.RefreshInterval > 0
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefreshInterval)
	return o, nil
}
