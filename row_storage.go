package table

import (
	"github.com/kelindar/table/internal/row"
)

// lookup borrows a stored cell and, for vectors, its packed bytes.
// The zero cell denotes a missing field. A row keeps its unpacked data until reset.
func (r *Row) lookup(field string, d definition, buf *row.Buffer) (cell, []byte, error) {
	var raw row.Payload
	if r.base.Block == nil {
		doc, err := r.unpack(buf)
		if err != nil {
			return cell{}, nil, err
		}
		raw = row.Payload{JSON: doc, Data: r.data}
	}
	v, data, ok := row.Lookup(r.ref(), &raw, field, d)
	if !ok {
		return cell{}, nil, invalidField(field)
	}
	return v, data, nil
}

func (r *Row) unpack(buf *row.Buffer) ([]byte, error) {
	if r.base.Block != nil {
		doc, _ := r.base.Block.Row.At(r.base.Slot)
		return doc, nil
	}
	// Delta rows are unpacked at most once per snapshot.
	if len(r.payload) > 0 && r.payload[0] != '{' {
		raw, err := buf.Cached(r.payload)
		if err != nil {
			return nil, err
		}
		r.payload, r.data = raw.JSON, raw.Data
	}
	return r.payload, nil
}
