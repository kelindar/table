package table

import (
	"encoding/json/jsontext"
	"fmt"
	"maps"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

// MarshalJSON returns the row's schema values as a JSON object with owned bytes.
func (r Row) MarshalJSON() ([]byte, error) {
	doc := row.Payload{Data: r.data}
	if err := doc.LoadRecord(recordState{Base: r.ref(), Payload: r.payload}, r.schema); err != nil {
		return nil, err
	}
	raw := doc.JSON
	var err error
	for field, value := range row.Edits(r.editField, r.editValue, r.edits) {
		raw, err = row.PatchJSON(raw, field, r.schema[field].Resolve(value))
		if err != nil {
			return nil, fmt.Errorf("table: patch row JSON: %w", err)
		}
	}
	return r.expandJSON(raw, doc.Data)
}

// Staged values already use their external form. Expand only the remaining
// stored dictionary indices and binary offsets.
func (r *Row) expandJSON(raw, data []byte) ([]byte, error) {
	var err error
	for id, d := range r.schema {
		if d.Kind != column.Dictionary && (len(data) == 0 || !d.Kind.Binary()) {
			continue
		}
		if _, staged := r.edits[id]; staged || id == r.editField {
			continue
		}
		input := codec.Lookup(raw, id)
		if !input.Exists() {
			continue
		}
		v, _, ok := column.BorrowCell(input, d, data)
		if !ok {
			return nil, ErrInvalidValue
		}
		raw, err = row.PatchJSON(raw, id, d.Resolve(v))
		if err != nil {
			return nil, err
		}
	}
	return raw, nil
}

// UnmarshalJSON stages schema-validated JSON field values on the row. It is
// intended for use inside Insert or Write; the table owns the eventual commit.
// Unlike Set, it skips values equal to the stored row unless the field is
// already staged. On error the row is unchanged.
// Fields omitted from the object keep their existing or staged values.
// The input is borrowed for the call; the row retains no reference to it.
func (r *Row) UnmarshalJSON(data []byte) error {
	if len(r.schema) == 0 {
		return ErrInvalidSchema
	}
	if string(data) == "{}" {
		return nil
	}
	next := *r
	next.edits = maps.Clone(next.edits)
	var err error
	var buf row.Buffer
	visit := func(field string, input gjson.Result) bool {
		err = next.stageJSON(field, input, &buf)
		return err == nil
	}
	if !codec.VisitCompact(data, visit) {
		if raw := jsontext.Value(data); !raw.IsValid() || raw.Kind() != '{' {
			return ErrInvalidValue
		}
		gjson.ParseBytes(data).ForEach(func(key, input gjson.Result) bool { return visit(key.String(), input) })
	}
	if err != nil {
		return err
	}
	*r = next
	return nil
}

// Compare against storage only when this field has no pending edit.
func (r *Row) stageJSON(field string, input gjson.Result, buf *row.Buffer) error {
	d, ok := r.schema[field]
	if !ok {
		return invalidField(field)
	}
	value, ok := column.CellFromGJSON(input, d)
	if err := r.validate(field, d, value, ok); err != nil {
		return err
	}
	_, staged := r.edits[field]
	if (r.base.Block != nil || len(r.payload) != 0) && !staged && r.editField != field {
		current, _, err := r.lookup(field, d, buf)
		if err != nil || current == value {
			return err
		}
	}
	r.stage(field, &value)
	return nil
}
