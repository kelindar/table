package table

import (
	"cmp"
	"encoding/binary"
	"maps"
	"sort"

	"github.com/kelindar/table/internal/identity"
	"github.com/zeebo/xxh3"
)

func schemaHash(schema Schema) uint64 { return fields(nil).hash(schema) }

func (defs fields) hash(schema Schema) uint64 {
	ids := make([]string, 0, len(schema))
	size := binary.MaxVarintLen64
	for id, decl := range schema {
		ids = append(ids, id)
		size += len(id) + len(decl) + 3
	}
	sort.Strings(ids)
	// Preserve the binary string slice followed by a type code or a
	// zero-prefixed declaration for each column, in the same sorted order.
	payload := binary.AppendUvarint(make([]byte, 0, size), uint64(len(ids)))
	for _, id := range ids {
		payload = binary.AppendUvarint(payload, uint64(len(id)))
		payload = append(payload, id...)
	}
	for _, id := range ids {
		decl := schema[id]
		if kind := scalarTypes[decl].kind; kind == TypeText || kind == TypeReal || kind == TypeDateTime {
			payload = append(payload, byte(kind))
			continue
		}
		decl = cmp.Or(defs[id].stored, decl)
		payload = append(payload, 0)
		payload = binary.AppendUvarint(payload, uint64(len(decl)))
		payload = append(payload, decl...)
	}
	return xxh3.Hash(payload)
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
