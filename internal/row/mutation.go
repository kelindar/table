package row

import (
	"fmt"
	"iter"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
)

// Existence describes a change in row visibility.
type Existence uint8

// Existence values are persisted in WAL entries and segments.
const (
	Unchanged Existence = iota
	Visible
	Deleted
)

// Mutation is the wire representation of an edit or existence change.
type Mutation struct {
	ID        string
	Stamp     codec.Stamp
	Existence Existence
	Field     string
	Value     schema.Cell
	Values    map[string]schema.Cell
}

// Apply replays a durable mutation into a checkpoint.
func (m Mutation) Apply(records map[string]codec.Record, defs map[string]schema.Definition) error {
	payload, changed, err := m.Prepare(records[m.ID], defs, KeepFrames)
	if err != nil || !changed {
		return err
	}
	m.Install(records, payload)
	return nil
}

// Edits yields staged values. Rows and mutations keep the first edit inline until a second field is set.
func Edits(field string, value schema.Cell, values map[string]schema.Cell) iter.Seq2[string, schema.Cell] {
	return func(yield func(string, schema.Cell) bool) {
		if field != "" {
			yield(field, value)
			return
		}
		for name, v := range values {
			if !yield(name, v) {
				return
			}
		}
	}
}

func (m Mutation) wins(fields map[string]codec.Stamp, field string) bool {
	old, ok := fields[field]
	return !ok || m.Stamp.Newer(old)
}

// Prepare reports whether any field or the existence stamp advances.
func (m Mutation) Prepare(current codec.Record, defs map[string]schema.Definition, mode Mode) ([]byte, bool, error) {
	var raw Payload
	var vector string
	for field, value := range Edits(m.Field, m.Value, m.Values) {
		if !m.wins(current.Fields, field) {
			continue
		}
		if err := raw.LoadRecord(current, defs); err != nil {
			return nil, false, fmt.Errorf("table: decode row payload: %w", err)
		}
		// A lone vector starts at offset zero. Borrow it until framing,
		// allocating a mutable section only if another binary field follows.
		switch {
		case vector != "" && value.Type.Binary():
			raw.Data = []byte(vector)
			vector = ""
		case len(raw.Data) == 0 && value.Type.VectorWidth() != 0:
			vector = value.Text
			value = schema.Cell{Type: schema.Integer}
		}
		if err := raw.Patch(field, value, defs); err != nil {
			return nil, false, fmt.Errorf("table: patch row field %q: %w", field, err)
		}
	}
	if raw.JSON == nil {
		return current.Payload, m.Existence != Unchanged && m.Stamp.Newer(current.Existence), nil
	}
	if vector != "" {
		return freezeBinary(raw.JSON, []byte(vector), mode), true, nil
	}
	return raw.Freeze(mode), true, nil
}

// Install publishes a prepared payload and advances winning field stamps.
func (m Mutation) Install(records map[string]codec.Record, payload []byte) {
	r := records[m.ID]
	if m.Existence != Unchanged && m.Stamp.Newer(r.Existence) {
		r.Exists = m.Existence == Visible
		r.Existence = m.Stamp
	}
	if r.Fields == nil && (m.Field != "" || len(m.Values) > 0) {
		r.Fields = make(map[string]codec.Stamp)
	}
	for field := range Edits(m.Field, m.Value, m.Values) {
		if m.wins(r.Fields, field) {
			r.Fields[field] = m.Stamp
		}
	}
	if payload != nil {
		r.Base = nil
	}
	r.Payload = payload
	records[m.ID] = r
}
