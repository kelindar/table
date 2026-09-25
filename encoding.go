package table

import (
	"fmt"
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
	payload, _ := kbinary.Marshal(ids)
	for _, id := range ids {
		field, _ := kbinary.Marshal(schema[id])
		payload = append(payload, field...)
	}
	return xxh3.Hash(payload)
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

func stampRow(row Row, stamp stamp) (string, stampedValue, map[string]stampedValue) {
	var field string
	var value stampedValue
	count := 0
	for id, current := range row.fields {
		if !current.changed {
			continue
		}
		if count == 0 {
			field = id
			value = stampedValue{Stamp: stamp, Value: current.value}
		}
		count++
	}
	switch count {
	case 0:
		return "", stampedValue{}, nil
	case 1:
		current := row.fields[field]
		current.changed = false
		row.fields[field] = current
		return field, value, nil
	}
	values := make(map[string]stampedValue, count)
	for id, current := range row.fields {
		if current.changed {
			values[id] = stampedValue{Stamp: stamp, Value: current.value}
			current.changed = false
			row.fields[id] = current
		}
	}
	return "", stampedValue{}, values
}

func copyRow(id string, r recordState, schema map[string]Field) Row {
	// Payloads are immutable; sharing them keeps snapshots independent without a copy.
	return Row{id: id, payload: r.Payload, schema: schema}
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
