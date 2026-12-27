package row

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
)

// Lookup borrows a stored cell and vector bytes from a sealed slot or a
// decoded payload. Missing fields return the zero cell. Invalid offsets fail.
func Lookup(ref *column.Ref, raw *Payload, field string, d schema.Definition) (schema.Cell, []byte, bool) {
	switch {
	case ref == nil:
		return raw.lookup(field, d)
	case d.Kind == schema.Boolean:
		if masks := ref.Block.Bools[field]; masks != nil {
			for bit := range masks {
				if masks[bit].Contains(ref.Slot) {
					return schema.Cell{Type: schema.Boolean, Integer: int64(bit)}, nil, true
				}
			}
		}
		return schema.Cell{}, nil, true
	default:
		v, data := ColumnCell(ref, field, d)
		return v, data, true
	}
}

func (raw *Payload) lookup(field string, d schema.Definition) (schema.Cell, []byte, bool) {
	input := codec.Lookup(raw.JSON, field)
	if !input.Exists() {
		return schema.Cell{}, nil, true
	}
	if d.Kind.Binary() {
		data, ok := schema.BinaryField(input, d, raw.Data)
		if !ok {
			return schema.Cell{}, nil, false
		}
		return schema.Cell{Type: d.Kind, Text: codec.Borrow(data)}, data, true
	}
	v, ok := schema.StoredCell(input, d, raw.Data)
	return v, nil, ok
}

// ColumnCell reads a sealed slot. Cells retain the stored dictionary index and original packed vector bytes.
func ColumnCell(ref *column.Ref, name string, d schema.Definition) (schema.Cell, []byte) {
	if ref.Block.Scalars != nil {
		c := ref.Block.Scalars[name]
		if c == nil {
			return schema.Cell{}, nil
		}
		if d.Kind == schema.Text {
			text, _ := c.At(ref.Slot)
			return schema.Cell{Type: d.Kind, Text: codec.Borrow(text)}, nil
		}
		bits := binary.LittleEndian.Uint64(c.Data[8*ref.Slot:])
		if d.Kind == schema.Integer {
			return schema.Cell{Type: d.Kind, Integer: int64(bits)}, nil
		}
		return schema.Cell{Type: d.Kind, Number: math.Float64frombits(bits)}, nil
	}
	if !d.Kind.Binary() {
		doc, _ := ref.Block.Row.At(ref.Slot)
		if d.Kind == schema.Integer {
			if n, ok := codec.LookupInteger(doc, name); ok {
				return schema.Cell{Type: d.Kind, Integer: n}, nil
			}
			return schema.Cell{}, nil
		}
		if v, ok := schema.StoredCell(codec.Lookup(doc, name), d, nil); ok {
			return v, nil
		}
		return schema.Cell{}, nil
	}
	data, ok := ref.Block.Fields[name].At(ref.Slot)
	if !ok {
		return schema.Cell{}, nil
	}
	return schema.Cell{Type: d.Kind, Text: codec.Borrow(data)}, data
}

// LoadRecord materializes one private row for mutation, JSON export or row checkpoints.
func (raw *Payload) LoadRecord(r codec.Record, defs map[string]schema.Definition) error {
	ref := r.Base
	switch {
	case raw.JSON != nil:
		return nil
	case ref == nil:
		return raw.Load(r.Payload)
	}
	doc, _ := ref.Block.Row.At(ref.Slot)
	raw.JSON = slices.Clone(doc)
	if len(doc) == 0 {
		raw.JSON = []byte("{}")
	}
	cols := ref.Block.Fields
	if ref.Block.Scalars != nil {
		cols = ref.Block.Scalars
	}
	for name := range cols {
		if v, _ := ColumnCell(ref, name, defs[name]); v.Type != 0 {
			if err := raw.Patch(name, v, defs); err != nil {
				return err
			}
		}
	}
	return nil
}
