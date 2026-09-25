// Package table provides a multi-writer table backed by an S3 bucket.
//
// A Store keeps a local cache, while uploaded immutable segments are the
// durable source of truth. Call Refresh to merge segments written by peers.
package table

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/wal"
)

const (
	objectSchema            = 1
	objectSegment           = 2
	objectCheckpoint        = 3
	objectCheckpointPointer = 4
	batchWindow             = 10 * time.Millisecond
	maxPending              = 4096
	maxUploads              = 4
	batchOverhead           = 128
	defaultMaxObjectBytes   = 64 << 20
	storageAttemptTimeout   = 5 * time.Second
)

// Options bounds buffering and object sizes. Zero fields use the defaults
// listed on each field; negative values make New fail.
type Options struct {
	// FlushInterval sets the maximum time queued writes wait before upload.
	// Default 10ms.
	FlushInterval time.Duration
	// WALDir enables a local write-ahead log when non-empty. The directory must
	// be stable across restarts that need local recovery. Default disabled.
	WALDir string
	// MaxBatchBytes caps each encoded segment. Default 1 MiB.
	MaxBatchBytes int64
	// MaxPendingWrites and MaxPendingBytes bound one table's unresolved writes.
	// Defaults 4096 writes and 64 MiB.
	MaxPendingWrites int
	MaxPendingBytes  int64
	// MaxStorePendingWrites and MaxStorePendingBytes bound the whole store.
	// Defaults 16384 writes and 256 MiB.
	MaxStorePendingWrites int
	MaxStorePendingBytes  int64
	// MaxValueBytes caps each text or select value. Default 1 MiB.
	MaxValueBytes int
	// MaxObjectBytes caps encoded objects and reads. Default 64 MiB.
	MaxObjectBytes int64
	// RefreshInterval enables periodic refresh when positive. Default disabled.
	RefreshInterval time.Duration
}

const (
	storeOpen uint32 = iota
	storeClosing
	storeClosed
)

var (
	// ErrInvalidSchema reports a missing, malformed, or conflicting schema.
	ErrInvalidSchema = errors.New("table: invalid schema")
	// ErrInvalidID reports an empty or path-like table or row ID.
	ErrInvalidID = errors.New("table: invalid ID")
	// ErrInvalidValue reports a value whose type is not accepted by its field.
	ErrInvalidValue = errors.New("table: invalid value")
	// ErrNotFound reports a missing table or row.
	ErrNotFound = errors.New("table: record not found")
	// ErrExists reports an attempt to create an existing table or restore a visible row.
	ErrExists = errors.New("table: record already exists")
	// ErrClosed reports an operation after the store has started closing.
	ErrClosed = errors.New("table: store is closed")
	// ErrBackpressure reports a full pending-write queue.
	ErrBackpressure = errors.New("table: pending writes full")
	// ErrTooLarge reports a value, mutation, or stored object above its configured limit.
	ErrTooLarge = errors.New("table: value too large")
	// ErrInvalidSegment reports a stored segment or checkpoint that violates
	// the table schema or timestamp format.
	ErrInvalidSegment = errors.New("table: invalid segment")
	// ErrCheckpointConflict reports repeated concurrent checkpoint pointer updates.
	ErrCheckpointConflict = errors.New("table: checkpoint pointer changed repeatedly")
)

// Type identifies the type accepted by a field.
type Type uint8

const (
	// TypeText accepts text values.
	TypeText Type = iota + 1
	// TypeNumber accepts numeric values.
	TypeNumber
	// TypeDate accepts date values.
	TypeDate
	// TypeSelect accepts selection values.
	TypeSelect
)

// Field describes one immutable table field.
type Field struct {
	Name string // Optional display name.
	Type Type   // Accepted value type.
}

// Schema maps stable field IDs to their definitions.
type Schema map[string]Field

// cell is the typed value carried by a staged edit or mutation.
type cell struct {
	Type   Type    // The active value type.
	Text   string  // Set when TypeText.
	Number float64 // Set when TypeNumber.
	Date   int64   // Unix nanoseconds when TypeDate.
	Select string  // Set when TypeSelect.
}

// Receipt waits for one mutation to reach S3. The mutation is already visible
// in the local table when the receipt is returned.
type Receipt struct {
	done chan struct{}
	once sync.Once
	err  error
}

// Store owns local table caches and S3 persistence. Writes are visible locally
// immediately; Receipt.Wait makes them durable in S3. With Options.WALDir,
// Write also syncs the local log before returning. A Store is safe for
// concurrent use.
type Store struct {
	bucket  *s3.Bucket
	storage objectStore
	prefix  string
	actor   string

	mu            sync.RWMutex // protects the table map
	tables        map[string]*Table
	options       Options
	budgetMu      sync.Mutex
	pendingWrites int
	pendingBytes  int64
	tasks         chan async.Task[struct{}]
	consumeOnce   sync.Once
	consume       async.Awaiter
	state         atomic.Uint32
	newSegmentID  func() (string, error)
	encodeSegment func(segment) ([]byte, error)
	ctx           context.Context
	cancel        context.CancelFunc
	refreshCtx    context.Context
	cancelRefresh context.CancelFunc
	refreshWG     sync.WaitGroup
}

// Table is a local view of one S3-backed table. Refresh merges segments written
// by other stores; reads do not refresh automatically. A Table is safe for
// concurrent use; a Row is not.
type Table struct {
	store  *Store
	id     string
	hash   uint64
	fields map[string]Field

	mu      sync.RWMutex // protects rows and all pending-write state
	records map[string]recordState
	known   map[string]struct{}
	clock   stamp

	queue        []queued
	queueBytes   int64
	retry        []batch
	pending      int
	pendingBytes int64
	options      Options
	wal          *wal.Log
	timer        *time.Timer
	flushMu      sync.Mutex // serializes timer flushes with Sync
	uploads      int
	uploadsDone  chan struct{}
	refresh      sync.Mutex // prevents concurrent reads of the same S3 segments
	checkpointMu sync.Mutex
	statusMu     sync.RWMutex
	lastRefresh  time.Time
	refreshErr   error
}

type queued struct {
	mutation  mutation
	receipt   *Receipt
	bytes     int64
	accounted bool
}

type batch struct {
	id    string
	key   string
	data  []byte
	items []queued
	err   error
}

type recordState struct {
	Exists    bool
	Existence stamp
	Fields    map[string]stamp
	Payload   []byte // Immutable compressed JSON; mutations replace the buffer.
}

type stampedValue struct {
	Stamp stamp
	Value cell
}

type mutation struct {
	ID       string
	Stamp    stamp
	SetExist bool
	Exists   bool
	Field    string
	Value    stampedValue
	Values   map[string]stampedValue
}

type segment struct {
	ID         string
	SchemaHash uint64
	CreatedAt  int64
	Mutations  []mutation
}

type diskCheckpoint struct {
	SchemaHash uint64
	Coverage   []string // Segment names safe to delete after this checkpoint is published.
	MaxClock   stamp
	Records    map[string]recordState
}

// stamp orders concurrent values deterministically. Actor breaks equal clocks.
type stamp struct {
	Physical int64
	Logical  uint32
	Actor    string
}
