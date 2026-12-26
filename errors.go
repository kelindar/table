package table

import (
	"errors"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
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
