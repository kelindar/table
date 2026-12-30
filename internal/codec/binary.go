package codec

import (
	"cmp"
	"encoding/binary"
	"slices"
	"strconv"

	"github.com/tidwall/gjson"
)

// Blob borrows a stored BLOB until the row reader advances.
type Blob struct {
	Bytes   []byte
	Private bool // Backed by this reader's decompression scratch.
}

// BoundBlob marks a BLOB column checked by the SQL binder.
type BoundBlob Blob

// Span identifies a binary field, including any length prefix.
type Span struct{ Offset, Size, Header int }

// Bytes borrows a validated field without its length prefix.
// A zero span denotes a scalar or missing field.
func (s Span) Bytes(data []byte) []byte {
	if s.Size == 0 {
		return nil
	}
	return data[s.Offset+s.Header : s.Offset+s.Size]
}

// Covers sorts spans in place and checks for gaps, overlaps and duplicate offsets.
func Covers(spans []Span, size int) bool {
	slices.SortFunc(spans, func(a, b Span) int { return cmp.Compare(a.Offset, b.Offset) })
	end := 0
	for _, s := range spans {
		if s.Offset != end {
			return false
		}
		end += s.Size
	}
	return end == size
}

func binaryOffset(ref gjson.Result, size, limit int) (int, bool) {
	if ref.Type != gjson.Number || size < 0 {
		return 0, false
	}
	offset, err := strconv.Atoi(ref.Raw)
	return offset, err == nil && offset >= 0 && offset <= limit-size
}

// BinaryRange locates a fixed-width field or, for width zero, a length-prefixed blob.
func BinaryRange(ref gjson.Result, width int, data []byte) (Span, bool) {
	off, ok := binaryOffset(ref, width, len(data))
	if !ok {
		return Span{}, false
	}
	if width > 0 {
		return Span{Offset: off, Size: width}, true
	}
	return blobSpan(data, off)
}

// LookupBlob decodes the byte offset directly from a validated row.
func LookupBlob(doc, data []byte, name string) ([]byte, bool) {
	off, ok := LookupInteger(doc, name)
	if !ok || uint64(off) >= uint64(len(data)) {
		return nil, false
	}
	span, ok := blobSpan(data, int(off))
	if !ok {
		return nil, false
	}
	return span.Bytes(data), true
}

func blobSpan(data []byte, off int) (Span, bool) {
	n, k := binary.Uvarint(data[off:])
	if k <= 0 || n > uint64(len(data)-off-k) {
		return Span{}, false
	}
	return Span{Offset: off, Size: k + int(n), Header: k}, true
}
