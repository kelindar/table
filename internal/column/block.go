// Package column stores immutable blocks of nullable packed values.
// Slots are local to a block. A reference keeps its original block alive.
package column

import (
	"context"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/kelindar/bitmap"
)

// Filter is an optional scan hint. SQL still evaluates the predicate for
// every candidate, including pending rows with no bitmap.
type Filter struct {
	Name string
	Bit  int
}

// Filters is the private context key for query-local []Filter hints.
type Filters struct{}

// Order is the immutable part of a seek shared across SQL executions.
type Order struct {
	Field                 string
	Text, Desc, ReverseID bool
	NullsHigh             bool // Position missing keys above all present keys in ascending order.
}

// Seek carries an exact SQL range or a full scan (empty Field) to a cursor. Missing values
// never match a range. A bound may include the row ID for keyset pages.
type Seek struct {
	ScanError     error // Deferred I/O failure from a paged scan.
	Cache         *ScanCache
	AggregateText string
	context.Context
	Order
	Scratch any // Cursor storage owned by one pooled SQL execution.
	Projection
	IntValue   int64
	TextValue  string
	KeyValid   bool
	Limit      int         // Projection batch hint. Zero leaves the batch unrestricted.
	Offset     *int        // Remaining offset after positioning a single sorted run.
	NextDirect func() bool // Advances the reader or covered projection.
	Reader     any         // *table.RowReader, nil for covered projections.
	Probe      bool        // Allow a heap scan on first use of a live snapshot.
	Low, High  Bound
	Prefix     string
	Equal      any
}

// Projection boxes only values requested by a generic SQL destination.
type Projection interface {
	ID() string
	BoxedKey() any
	BoxedID() any
}

// IndexName describes the columns used by an opened ordered cursor.
func (q *Seek) IndexName() string {
	if q.Prefix != "" {
		return q.Prefix + ", " + q.Field
	}
	return q.Field
}

// Bound is a lower or upper limit in binary order. A nil Value means unbounded.
type Bound struct {
	Value            any
	ID               string
	Tuple, Inclusive bool
}

// Block stores scalars in the built-in _row column and extracts blobs and
// vectors into Fields. A user field called _row remains unambiguous.
type Block struct {
	Part  uint8 `binary:"-"` // Local block number within a paged shard.
	Paged bool  `binary:"-"` // Detach retained rows from evictable pages.
	// Compact blocks in a resident view store fixed-width IDs back to back.
	IDWidth int                `binary:"-"`
	IDs     string             `binary:"-"`
	Scalars map[string]*Values `binary:"-"`
	rows    int
	Refs    []Ref `binary:"-"` // Stable slot identities, shared by all readers.
	Row     Values
	Fields  map[string]*Values

	// Derived from Row. Missing booleans belong to neither mask.
	Bools map[string]*[2]bitmap.Bitmap `binary:"-"`
}

// IndexBool records a validated zero or one in its corresponding mask.
func (b *Block) IndexBool(name string, slot uint32, value int64) {
	masks := b.Bools[name]
	if masks == nil {
		if b.Bools == nil {
			b.Bools = make(map[string]*[2]bitmap.Bitmap)
		}
		masks = new([2]bitmap.Bitmap)
		b.Bools[strings.Clone(name)] = masks
	}
	masks[value].Set(slot)
}

// Ref identifies one row in an immutable block.
type Ref struct {
	ID        string
	Block     *Block
	Slot      uint32
	FrameSize uint32 // Original compressed size for checkpoint shard budgeting.
}

// RefAt returns a value so scans need no per-slot pointer or allocation.
func (b *Block) RefAt(slot uint32) Ref {
	if b.Refs != nil {
		return b.Refs[slot]
	}
	width := b.IDWidth
	start := int(slot) * width
	return Ref{ID: b.IDs[start : start+width], Block: b, Slot: slot}
}

// Len is the number of logical slots, including empty and deleted rows.
func (b *Block) Len() int { return b.rows }

// SealRows validates the built-in scalar column.
func (b *Block) SealRows(n int) bool {
	b.rows = n
	return b.Row.Seal(n, 0)
}

// Copy appends a sealed slot without decoding or rebuilding its fields.
func (b *Block) Copy(slot uint32, from *Ref) int {
	size := 0
	if doc, ok := from.Block.Row.At(from.Slot); ok {
		b.Row.Append(slot, 0, doc)
		size += len(doc)
	}
	for name, masks := range from.Block.Bools {
		for i := range masks {
			if masks[i].Contains(from.Slot) {
				b.IndexBool(name, slot, int64(i))
			}
		}
	}
	for name, col := range from.Block.Fields {
		data, ok := col.At(from.Slot)
		if !ok {
			continue
		}
		b.AppendBinary(name, slot, col.width, data)
		size += len(data)
	}
	return size
}

// AppendBinary copies a blob or vector, borrowing the input key and bytes
// only for the duration of the call.
func (b *Block) AppendBinary(name string, slot uint32, width int, data []byte) {
	c := b.Fields[name]
	if c == nil {
		c = new(Values)
		b.Fields[strings.Clone(name)] = c
	}
	c.Append(slot, width, data)
}

// Values stores only present values. Ends contains exclusive byte offsets
// for variable-length values. Fixed-width values need no offset array.
type Values struct {
	Valid bitmap.Bitmap
	Ends  []uint32
	Data  []byte

	width int
	ranks []uint32
}

// Append adds a present value. Callers visit slots in increasing order.
func (c *Values) Append(slot uint32, width int, data []byte) {
	c.Valid.Set(slot)
	c.Data = append(c.Data, data...)
	if width == 0 {
		c.Ends = append(c.Ends, uint32(len(c.Data)))
	}
}

// Seal checks all bounds before publication. Sparse columns need just one
// prefix count per bitmap word to address their packed values in constant time.
func (c *Values) Seal(rows, width int) bool {
	n := c.Valid.Count()
	if n > rows || len(c.Valid) > (rows+63)/64 {
		return false
	}
	if last, ok := c.Valid.Max(); ok && int(last) >= rows {
		return false
	}
	c.width = width
	if n != rows {
		c.ranks = make([]uint32, len(c.Valid))
		var rank uint32
		for i, word := range c.Valid {
			c.ranks[i] = rank
			rank += uint32(bits.OnesCount64(word))
		}
	}
	if width > 0 {
		return len(c.Ends) == 0 && int64(n)*int64(width) == int64(len(c.Data))
	}
	var end uint32
	for _, v := range c.Ends {
		if v < end {
			return false
		}
		end = v
	}
	return len(c.Ends) == n && int(end) == len(c.Data)
}

// At borrows the value at slot. An empty value is distinct from a missing one.
func (c *Values) At(slot uint32) ([]byte, bool) {
	if c == nil || !c.Valid.Contains(slot) {
		return nil, false
	}
	i := int(slot)
	if c.ranks != nil {
		word := slot >> 6
		mask := uint64(1)<<(slot&63) - 1
		i = int(c.ranks[word]) + bits.OnesCount64(c.Valid[word]&mask)
	}
	if c.width > 0 {
		start := i * c.width
		return c.Data[start : start+c.width : start+c.width], true
	}
	var start uint32
	if i > 0 {
		start = c.Ends[i-1]
	}
	return c.Data[start:c.Ends[i]:c.Ends[i]], true
}

// ScanCache holds unfiltered aggregate inputs for one immutable snapshot.
// Values omit NULLs and preserve scan order for floating-point accumulation.
type ScanCache struct {
	Mu     sync.Mutex
	Rows   int
	Fields map[string]Ints
	Text   map[string]*Text
}

// Text holds one immutable scan column. The binary-collation bounds are
// populated only after a complete extrema scan.
type Text struct {
	Values
	Bounds atomic.Pointer[[2]string]
}

// CachedText returns only published, immutable columns. A competing
// builder leaves a nil entry or a placeholder without offsets.
func (q *Seek) CachedText() *Text {
	c := q.Cache
	if c == nil || !c.Mu.TryLock() {
		return nil
	}
	defer c.Mu.Unlock()
	v := c.Text[q.AggregateText]
	if v == nil || v.Ends == nil {
		return nil
	}
	return v
}

// Ints keeps aggregate inputs compact and records the original NULL positions
// so grouped scans can advance several columns in lockstep.
type Ints struct {
	Values  []int64
	Small   []int32
	Nulls   bitmap.Bitmap
	Total   float64
	Sum     int64 // Exact within the scan cache budget.
	Unique  bool  // All non-NULL values are known to be distinct.
	skipped int
}

// Append starts narrow and widens once if a value exceeds int32.
func (c *Ints) Append(i, rows int, v int64, ok bool) {
	if !ok {
		if c.Nulls == nil {
			c.Nulls = make(bitmap.Bitmap, (rows+63)/64)
		}
		c.Nulls.Set(uint32(i))
		return
	}
	c.Total += float64(v)
	switch {
	case c.Values != nil:
		c.Values = append(c.Values, v)
	case int64(int32(v)) == v:
		if c.Small == nil {
			c.Small = make([]int32, 0, rows)
		}
		c.Small = append(c.Small, int32(v))
		c.Sum += v
	default:
		c.Values = make([]int64, len(c.Small), rows)
		for j, x := range c.Small {
			c.Values[j] = int64(x)
		}
		c.Small = nil
		c.Values = append(c.Values, v)
	}
}

// Len counts non-NULL values.
func (c *Ints) Len() int { return len(c.Values) + len(c.Small) }

// At reads a packed value by its non-NULL position.
func (c *Ints) At(i int) int64 {
	if c.Small != nil {
		return int64(c.Small[i])
	}
	return c.Values[i]
}

// Next advances a private copy of the column in row order.
func (c *Ints) Next(i int) (int64, bool) {
	if c.Nulls.Contains(uint32(i)) {
		c.skipped++
		return 0, false
	}
	return c.At(i - c.skipped), true
}
