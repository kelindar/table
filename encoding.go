package table

import (
	"bytes"
	"maps"
	"sort"
	"strings"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/table/internal/identity"
	"github.com/zeebo/xxh3"
)

func schemaHash(schema Schema) uint64 { return fields(nil).hash(schema) }

func (defs fields) hash(schema Schema) uint64 {
	ids := make([]string, 0, len(schema))
	for id := range schema {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var payload bytes.Buffer
	_ = kbinary.MarshalTo(ids, &payload)
	for _, id := range ids {
		// Preserve the original scalar hashes for existing segments and WALs.
		switch decl := schema[id]; decl {
		case "TEXT":
			payload.WriteByte(byte(TypeText))
		case "REAL":
			payload.WriteByte(byte(TypeReal))
		case "DATETIME":
			payload.WriteByte(byte(TypeDateTime))
		default:
			if old := defs[id].legacyEnum; old != "" {
				decl = old
			}
			if defs[id].legacy {
				decl = strings.Replace(decl, "VECTOR32(", "VECTOR(", 1)
			}
			payload.WriteByte(0)
			_ = kbinary.MarshalTo(decl, &payload)
		}
	}
	return xxh3.Hash(payload.Bytes())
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
