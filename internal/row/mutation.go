package row

import (
	"fmt"
	"iter"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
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

// Valid checks a WAL or segment mutation before replay.
func (m *Mutation) Valid(defs map[string]schema.Definition, maxBytes int) bool {
	switch {
	case !identity.Valid(m.ID), !m.Stamp.Valid(), m.Existence > Deleted:
		return false
	case m.Field != "":
		return len(m.Values) == 0 && schema.ValidValue(defs[m.Field], m.Value, maxBytes)
	case m.Value != (schema.Cell{}), m.Existence == Unchanged && len(m.Values) == 0:
		return false
	}
	for field, value := range m.Values {
		if !schema.ValidValue(defs[field], value, maxBytes) {
			return false
		}
	}
	return true
}

// Replay tracks the newest stamp and estimated growth of a checkpoint batch.
type Replay struct {
	Clock   codec.Stamp
	Growth  int64
	layouts codec.Layouts
}

// Apply merges one durable edit and accounts for its effect on the batch.
func (m Mutation) Apply(records map[string]codec.Record, defs map[string]schema.Definition, batch *Replay) error {
	r, ok := records[m.ID]
	payload, changed, err := m.Prepare(r, defs, KeepFrames)
	if err != nil {
		return err
	}
	if m.Stamp.Newer(batch.Clock) {
		batch.Clock = m.Stamp
	}
	if changed {
		records[m.ID] = m.Install(r, payload, &batch.layouts)
		batch.Growth += int64(len(payload) - len(r.Payload))
		if !ok {
			batch.Growth += int64(len(m.ID)) + 128
		}
	}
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

// Prepare reports whether any field or the existence stamp advances.
func (m *Mutation) Prepare(current codec.Record, defs map[string]schema.Definition, mode Mode) ([]byte, bool, error) {
	var raw Payload
	var vector string
	for field, value := range Edits(m.Field, m.Value, m.Values) {
		if !current.Accepts(field, m.Stamp) {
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

// Install advances the owned field stamps and attaches the prepared payload.
func (m *Mutation) Install(r codec.Record, payload []byte, layouts *codec.Layouts) codec.Record {
	if m.Existence != Unchanged && m.Stamp.Newer(r.Existence) {
		r.Exists = m.Existence == Visible
		r.SetExistence(m.Stamp)
	}
	fresh := r.Len() == 0 && (m.Field != "" || len(m.Values) > 0)
	if fresh {
		r.Fields = layouts.Start(r.Existence, max(1, len(m.Values)))
	}
	for field := range Edits(m.Field, m.Value, m.Values) {
		r.Advance(field, m.Stamp)
	}
	if fresh {
		layouts.Share(&r.Fields)
	}
	if payload != nil {
		r.Base = nil
	}
	r.Payload = payload
	return r
}
