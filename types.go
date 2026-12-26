package table

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

const (
	objectSchema            = column.ObjectTag
	objectSegment           = 2
	objectCheckpoint        = 3
	objectCheckpointPointer = 4
	objectMutation          = codec.MutationKind
	batchWindow             = 10 * time.Millisecond
	maxPending              = 4096
	maxUploads              = 4
	uploadBacklog           = 256 // Absorb multi-table Flush bursts without scheduling a retry per table.
	batchOverhead           = 128
	defaultMaxObjectBytes   = 64 << 20
	storageAttemptTimeout   = 5 * time.Second
	defaultRefreshInterval  = 5 * time.Second
	checkpointSegmentLimit  = 64
	idleIntervals           = 12
)

const (
	storeOpen uint32 = iota
	storeClosing
	storeClosed
)

var (
	// ErrInvalidSchema reports a missing, malformed, or conflicting schema.
	ErrInvalidSchema = column.ErrInvalid
	// ErrInvalidID reports an empty or path-like table or row ID.
	ErrInvalidID = errors.New("table: invalid ID")
	// ErrInvalidValue reports a value whose type is not accepted by its field.
	ErrInvalidValue = row.ErrInvalidValue
	// ErrReadOnly reports an attempt to modify a historical table.
	ErrReadOnly = errors.New("table: read-only version")
	// ErrNotFound reports a missing table, version or row.
	ErrNotFound = errors.New("table: record not found")
	// ErrExists reports an attempt to restore a visible row.
	ErrExists = errors.New("table: record already exists")
	// ErrClosed reports an operation requiring an open store after closing starts.
	ErrClosed = errors.New("table: store is closed")
	// ErrBackpressure reports a full pending-write queue.
	ErrBackpressure = errors.New("table: pending writes full")
	// ErrTooLarge reports a value, mutation, or stored object above its configured limit.
	ErrTooLarge = store.ErrTooLarge
	// ErrInvalidSegment reports a stored segment or checkpoint that violates
	// the table schema or timestamp format.
	ErrInvalidSegment = checkpoint.ErrInvalidSegment
	// errCheckpointConflict reports repeated concurrent checkpoint pointer updates.
	errCheckpointConflict = errors.New("table: checkpoint pointer changed repeatedly")
)

// IsNotFound reports whether err is ErrNotFound or wraps it. It returns false
// for nil and errors unrelated to a missing table or row.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// Schema maps field IDs to TEXT, REAL, INTEGER, BOOLEAN, DATETIME, BLOB,
// JSON, VECTOR8(n), VECTOR16(n) or VECTOR32(n).
// Type names ignore case. Use a column CHECK or shorthand such as
// "TEXT IN ('a','b')" and "INTEGER >= 0". Missing fields are allowed.
// Double a single quote inside a label to escape it.
type Schema map[string]string

// Type identifies the type accepted by a field.
type Type uint8

const (
	// TypeText accepts text values.
	TypeText = Type(column.Text)
	// TypeReal accepts numeric values.
	TypeReal = Type(column.Real)
	// TypeDateTime accepts time.Time values.
	TypeDateTime = Type(column.DateTime)
	// TypeInteger stores signed 64-bit integers.
	TypeInteger = Type(column.Integer)
	// TypeBoolean stores true and false.
	TypeBoolean = Type(column.Boolean)
	// TypeJSON stores a single JSON value.
	TypeJSON = Type(column.JSON)

	// TypeVector8 stores signed bytes and a per-vector float32 scale.
	TypeVector8 = Type(column.Vector8)
	// TypeVector16 stores IEEE binary16 components.
	TypeVector16 = Type(column.Vector16)
	// TypeVector32 stores IEEE binary32 components.
	TypeVector32 = Type(column.Vector32)
	// TypeBlob stores variable-length byte strings.
	TypeBlob = Type(column.Blob)
)

type cell = column.Cell
type definition = column.Definition
type fields map[string]definition

func (s Schema) compile() (Schema, fields, error) {
	return column.Compile(s)
}

func (defs fields) hash(s Schema) uint64 {
	return column.Hash(s, defs)
}

// Receipt reports a mutation's admission error or waits for its S3 durability.
// An admitted mutation is already visible locally. A Receipt can be copied and
// waited on concurrently. The zero value succeeds immediately.
type Receipt struct {
	done chan struct{}
	ctx  context.Context // the caller's context bounds Wait, not background uploads
	err  error
}

// Store manages local tables and uploads accepted writes automatically.
// Writes are visible locally as soon as they are accepted. With [WithWAL],
// the store also saves them to the local log before returning.
// A Store is safe for concurrent use. Create it with [New].
type Store struct {
	storage       objectStore
	prefix        string
	destination   string
	actor         string
	started       time.Time // immutable monotonic origin for table activity.
	closeGate     wait.Gate // serializes Close attempts
	opening       map[string]*openWait
	tables        map[string]*Table
	options       options
	mu            sync.Mutex // protects the table registry and pending totals. Never held across I/O.
	opened        []*Table
	pending       int
	pendingBytes  int64
	uploads       *upload.Pool
	longUploads   atomic.Int32
	state         atomic.Uint32
	newSegmentID  func() (string, error)
	encodeSegment func(segmentOf[queued]) ([]byte, error)
	ctx           context.Context
	cancel        context.CancelFunc
	refreshCtx    context.Context
	cancelRefresh context.CancelFunc
	maintenance   chan struct{}
	longRunning   atomic.Int32
}

// Table is a local view of an S3-backed table, obtained from [Store.Open].
// Active tables pull changes automatically. Concurrent edits to different
// fields merge. For the same field, the latest timestamp wins, with writer
// ID breaking ties. A Table is safe for concurrent use. A [Row] is not.
type Table struct {
	store       *Store
	historical  bool
	id          string
	hash        uint64
	schema      Schema
	fields      fields
	maxRowBytes int64

	mu            sync.RWMutex // protects the row view and refresh status
	records       map[string]recordState
	columns       columnIndex
	visible       int
	cursors       map[*rowView]struct{}
	known         map[string]segmentState // last listing or local upload generation
	generation    uint64
	clock         stamp
	lastUsed      atomic.Int64 // elapsed nanoseconds since store.started.
	lastRefresh   time.Time
	refreshErr    error
	compactionErr error

	commandMu   wait.Gate     // serializes mutations and queue changes; take before mu
	waiting     atomic.Int32  // WAL writers waiting on commandMu
	handoff     chan struct{} // Pass commandMu directly to a queued WAL writer.
	storageGate wait.Gate     // serializes storage operations without a resident worker.

	// Serialized by storageGate.
	maintenance
	prefix     snapshot // Cached segment prefix of the current version page.
	covered    snapshot // Immutable segment coverage used by repeated pins.
	checkpoint string
	shards     []checkpoint.Shard

	// commandMu protects this mutable state.
	lastError    error
	group        *writeGroup
	staged       []stagedWrite
	queue        []queued
	queueBytes   int64
	batches      []*batch
	pending      int
	pendingBytes int64
	wal          *wal.Log
	timer        *time.Timer
	flushAt      time.Time
}

// Only Mutation is exported so segment encoding skips local queue metadata.
type queued struct {
	Mutation mutation
	pos      wal.Position
	done     chan struct{}
	size     int64
}

type batch struct {
	key     string // key and data are immutable after preparation.
	data    []byte
	items   []queued
	size    int64 // total bytes reserved by the queued mutations
	index   int
	running bool
	attempt int
	budget  time.Duration
	retryAt time.Time
}

type recordState = codec.Record

type mutation = row.Mutation
type existence = row.Existence

const (
	existenceUnchanged = row.Unchanged
	existenceVisible   = row.Visible
	existenceDeleted   = row.Deleted
	keepFrames         = row.KeepFrames
	cacheRows          = row.CacheRows
)

type segment = segmentOf[mutation]

// Encode directly from the queue. Decoding only needs the mutations.
type segmentOf[T mutation | queued] struct {
	ID         string
	SchemaHash uint64
	Mutations  []T
}

type diskCheckpoint = codec.Checkpoint

type stamp = codec.Stamp
