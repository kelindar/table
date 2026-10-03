// Package table provides a multi-writer table backed by an S3 bucket.
//
// A Store keeps a local cache, while uploaded immutable segments are the
// durable source of truth. Background maintenance refreshes active tables.
package table

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wal"
)

const (
	objectSchema            = 1
	objectSegment           = 2
	objectCheckpoint        = 3
	objectCheckpointPointer = 4
	objectMutation          = codec.MutationKind
	batchWindow             = 10 * time.Millisecond
	maxPending              = 4096
	maxUploads              = 4
	batchOverhead           = 128
	defaultMaxObjectBytes   = 64 << 20
	storageAttemptTimeout   = 5 * time.Second
	defaultRefreshInterval  = 5 * time.Second
	checkpointSegmentLimit  = 64
	idleIntervals           = 12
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
	// Decoded rows are bounded by the schema and MaxValueBytes instead.
	MaxObjectBytes int64
	// RefreshInterval controls background refresh and idle hibernation. Zero uses
	// the default.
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
	ErrBackpressure = upload.ErrBackpressure
	// ErrTooLarge reports a value, mutation, or stored object above its configured limit.
	ErrTooLarge = store.ErrTooLarge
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
	Text   string  // Set when TypeText or TypeSelect.
	Number float64 // Set when TypeNumber.
	Date   int64   // Unix nanoseconds when TypeDate.
}

// Receipt waits for one mutation to reach S3. The mutation is already visible
// in the local table when the receipt is returned.
type Receipt struct {
	done chan struct{}
}

// Store owns local table caches and S3 persistence. Writes are visible locally
// immediately; Receipt.Wait makes them durable in S3. With Options.WALDir,
// Write also syncs the local log before returning. A Store is safe for
// concurrent use.
type Store struct {
	storage       objectStore
	prefix        string
	actor         string
	lifecycle     chan struct{}
	tables        map[string]*Table
	options       Options
	budgetMu      sync.Mutex
	pending       int
	pendingBytes  int64
	uploads       *upload.Pool
	state         atomic.Uint32
	newSegmentID  func() (string, error)
	encodeSegment func(segment) ([]byte, error)
	ctx           context.Context
	cancel        context.CancelFunc
	refreshCtx    context.Context
	cancelRefresh context.CancelFunc
	maintenance   async.Awaiter
}

// Table is a local view of one S3-backed table. Refresh merges segments written
// by other stores; background maintenance does this for active tables. A Table
// is safe for concurrent use; a Row is not.
type Table struct {
	store       *Store
	id          string
	hash        uint64
	schema      Schema
	maxRowBytes int64

	mu          sync.RWMutex // protects the row view, activity, and refresh status
	records     map[string]recordState
	known       map[string]struct{}
	clock       stamp
	lastUsed    time.Time
	checkpoint  string
	lastRefresh time.Time
	refreshErr  error

	commandMu    sync.Mutex // serializes write buffering separately from storage I/O
	storageTasks chan async.Task[struct{}]
	storageLoop  async.Awaiter

	// commandMu protects this mutable state.
	queue        []queued
	queueBytes   int64
	batches      []*batch
	pending      int
	pendingBytes int64
	wal          *wal.Log
	timer        *time.Timer
	flushAt      time.Time
}

type queued struct {
	mutation mutation
	receipt  *Receipt
	size     int64
}

type batch struct {
	key     string // key and data are immutable after preparation.
	data    []byte
	items   []queued
	index   int
	running bool
}

type recordState = codec.Record

type existence uint8

const (
	existenceUnchanged existence = iota
	existenceVisible
	existenceDeleted
)

type mutation struct {
	ID        string
	Stamp     stamp
	Existence existence
	Field     string
	Value     cell
	Values    map[string]cell
}

type segment struct {
	ID         string
	SchemaHash uint64
	Mutations  []mutation
}

type diskCheckpoint = codec.Checkpoint

type stamp = codec.Stamp
