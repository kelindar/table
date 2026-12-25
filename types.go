package table

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wal"
)

const (
	legacySchema            = 1
	objectSchema            = 6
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
	ErrInvalidSchema = errors.New("table: invalid schema")
	// ErrInvalidID reports an empty or path-like table or row ID.
	ErrInvalidID = errors.New("table: invalid ID")
	// ErrInvalidValue reports a value whose type is not accepted by its field.
	ErrInvalidValue = errors.New("table: invalid value")
	// ErrNotFound reports a missing table or row.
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
	ErrInvalidSegment = errors.New("table: invalid segment")
	// errCheckpointConflict reports repeated concurrent checkpoint pointer updates.
	errCheckpointConflict = errors.New("table: checkpoint pointer changed repeatedly")
)

// IsNotFound reports whether err is ErrNotFound or wraps it. It returns false
// for nil and errors unrelated to a missing table or row.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// Type identifies the type accepted by a field.
type Type uint8

const (
	// TypeText accepts text values.
	TypeText Type = iota + 1
	// TypeReal accepts numeric values.
	TypeReal
	// TypeDateTime accepts time.Time values.
	TypeDateTime
	// dictionaryText stores a TEXT IN label index (wire type 4).
	dictionaryText
	legacyVector // Original Base64 float32 mutation, read only.
	// TypeInteger stores signed 64-bit integers.
	TypeInteger
	// TypeBoolean stores true and false.
	TypeBoolean
	// TypeJSON stores a single JSON value.
	TypeJSON
)

// Packed field kinds reserve the high bit. The row codec only needs
// this flag and the byte width from the compiled definition.
const binaryType Type = 0x80

const (
	// TypeVector8 stores signed bytes and a per-vector float32 scale.
	TypeVector8 Type = binaryType + iota
	// TypeVector16 stores IEEE binary16 components.
	TypeVector16
	// TypeVector32 stores IEEE binary32 components.
	TypeVector32
	// TypeBlob stores variable-length byte strings.
	TypeBlob
)

// cell is the typed value carried by a staged edit or mutation.
type cell struct {
	Type    Type    // The active value type.
	Text    string  // Text, compact JSON or immutable packed bytes for binary fields.
	Number  float64 // Number or zero-based dictionary index.
	Integer int64   // Integer, boolean (0/1), or Unix nanoseconds.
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
	actor         string
	started       time.Time // immutable monotonic origin for table activity.
	closeGate     gate      // serializes Close attempts
	opening       map[string]*openWait
	tables        map[string]*Table
	options       options
	mu            sync.Mutex // protects the table registry and pending totals. Never held across I/O.
	opened        []*Table
	pending       int
	pendingBytes  int64
	uploads       *upload.Pool
	state         atomic.Uint32
	newSegmentID  func() (string, error)
	encodeSegment func(segmentOf[queued]) ([]byte, error)
	ctx           context.Context
	cancel        context.CancelFunc
	refreshCtx    context.Context
	cancelRefresh context.CancelFunc
	maintenance   chan struct{}
}

// Table is a local view of an S3-backed table, obtained from [Store.Open].
// Active tables pull changes automatically. Concurrent edits to different
// fields merge. For the same field, the latest timestamp wins, with writer
// ID breaking ties. A Table is safe for concurrent use. A [Row] is not.
type Table struct {
	store       *Store
	id          string
	hash        uint64
	schema      Schema
	fields      fields
	maxRowBytes int64

	mu          sync.RWMutex // protects the row view and refresh status
	records     map[string]recordState
	visible     int
	cursors     map[*rowView]struct{}
	known       map[string]uint64 // last listing or local upload generation
	generation  uint64
	clock       stamp
	lastUsed    atomic.Int64 // elapsed nanoseconds since store.started.
	lastRefresh time.Time
	refreshErr  error

	commandMu   gate          // serializes mutations and queue changes; take before mu
	waiting     atomic.Int32  // WAL writers waiting on commandMu
	handoff     chan struct{} // Pass commandMu directly to a queued WAL writer.
	storageGate gate          // serializes storage operations without a resident worker.

	// Serialized by storageGate.
	checkpoint           string
	shards               []shard
	polled               int64 // lastUsed observed at the last maintenance poll
	pollDelay, skipPolls int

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
	retryAt time.Time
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

type segment = segmentOf[mutation]

// Encode directly from the queue. Decoding only needs the mutations.
type segmentOf[T mutation | queued] struct {
	ID         string
	SchemaHash uint64
	Mutations  []T
}

type diskCheckpoint = codec.Checkpoint

type stamp = codec.Stamp
