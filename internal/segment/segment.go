// Package segment encodes and validates immutable groups of row mutations.
package segment

import (
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
)

// Kind identifies a segment in the KTBL format.
const Kind = 2

// Overhead reserves space for the segment header when grouping queued writes.
const Overhead = 128

// Segment encodes queued items directly. Only the mutation is exported by
// each queue item, so readers can decode the same bytes as []row.Mutation.
type Segment[T any] struct {
	ID         string
	SchemaHash uint64
	Mutations  []T
}

// Encode uses the estimated size of the mutations to preallocate the frame.
func (s Segment[T]) Encode(size int64) ([]byte, error) {
	return codec.PackSized(Kind, s, int(size)+Overhead)
}

// Valid validates all mutations before any are applied to the table.
func Valid(s Segment[row.Mutation], defs map[string]schema.Definition, maxBytes int) bool {
	if !identity.Valid(s.ID) || len(s.Mutations) == 0 {
		return false
	}
	for i := range s.Mutations {
		if !s.Mutations[i].Valid(defs, maxBytes) {
			return false
		}
	}
	return true
}

// Fits measures a borderline write with a full-length segment ID.
func Fits(m row.Mutation, hash uint64, limit int64) bool {
	s := Segment[row.Mutation]{ID: "xxxxxxxxxxxxxxxxxxxxxx", SchemaHash: hash, Mutations: []row.Mutation{m}}
	size, err := codec.Size(s)
	return err == nil && size <= limit
}

// Prefix groups up to count queued writes, always trying the first one.
// An estimate can exceed the limit even when the encoded segment fits.
func Prefix(count int, limit int64, sizeAt func(int) int64) (int, int64) {
	if count == 0 {
		return 0, 0
	}
	size := sizeAt(0)
	for i := 1; i < count; i++ {
		next := sizeAt(i)
		if size+next > limit-Overhead {
			return i, size
		}
		size += next
	}
	return count, size
}
