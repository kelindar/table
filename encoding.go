package table

import (
	"bytes"
	"fmt"
	"maps"
	"sort"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/table/internal/identity"
	"github.com/zeebo/xxh3"
)

func schemaHash(schema Schema) uint64 {
	ids := make([]string, 0, len(schema))
	for id := range schema {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var payload bytes.Buffer
	_ = kbinary.MarshalTo(ids, &payload)
	for _, id := range ids {
		_ = kbinary.MarshalTo(schema[id], &payload)
	}
	return xxh3.Hash(payload.Bytes())
}

func (s Schema) validate() error {
	if len(s) == 0 {
		return fmt.Errorf("%w: no fields", ErrInvalidSchema)
	}
	for id, field := range s {
		if id == "" || field.Type < TypeText || field.Type > TypeSelect {
			return ErrInvalidSchema
		}
	}
	return nil
}

func validateID(id string) error {
	if !identity.Valid(id) {
		return ErrInvalidID
	}
	return nil
}

func rowChanges(row Row) (string, cell, map[string]cell) {
	switch {
	case row.edits == nil && row.editField != "":
		return row.editField, row.editValue, nil
	case len(row.edits) == 0:
		return "", cell{}, nil
	case len(row.edits) == 1:
		for field, value := range row.edits {
			return field, value, nil
		}
	}
	// The queued mutation must not share the returned row's mutable edits.
	return "", cell{}, maps.Clone(row.edits)
}

func newer(a, b stamp) bool {
	switch {
	case a.Physical != b.Physical:
		return a.Physical > b.Physical
	case a.Logical != b.Logical:
		return a.Logical > b.Logical
	default:
		return a.Actor > b.Actor
	}
}
