package table

import (
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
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

// RowReader reuses decompression and vector buffers across rows in a scan.
// The zero value is ready for use. Do not copy a reader after first use or
// share it between goroutines.
type RowReader struct {
	row    Row
	buf    row.Buffer
	vector []float32
	doc    *jsonField
	text   *scanText
}

type jsonField struct {
	name  string
	value gjson.Result
}

// Reset borrows row until the next Reset or the end of the row's lifetime,
// whichever comes first. It invalidates any vector returned by Get.
func (r *RowReader) Reset(row Row) {
	r.row = row
	if r.doc != nil {
		*r.doc = jsonField{}
	}
}

// Invalidate decoded data before moving a cursor. A covered index
// scan has no destination reader.
func (r *RowReader) nextRow() *Row {
	if r == nil {
		return nil
	}
	r.row.data = nil
	if r.doc != nil {
		*r.doc = jsonField{}
	}
	return &r.row
}

// ID returns the current row ID.
func (r *RowReader) ID() string { return r.row.ID() }

// BorrowText returns a text field valid until the next Reset. Use Get[string]
// to keep the string beyond the current row.
func (r *RowReader) BorrowText(field string) (string, bool) {
	s, _, ok := r.BorrowTextKey(field)
	return s, ok
}

// BorrowTextKey also returns a one-based dictionary key, or zero for
// plain text. Keys are local to a column. Text is borrowed until Reset.
func (r *RowReader) BorrowTextKey(field string) (string, int64, bool) {
	if t := r.text; t != nil && t.name == field {
		if t.valid && t.ids != nil {
			return t.value, int64(t.ids[t.value]) + 1, true
		}
		return t.value, 0, t.valid
	}
	row := &r.row
	d := row.schema[field]
	if row.hasEdits() || d.Kind != column.Text && d.Kind != column.Dictionary {
		s, ok := row.Get[string](field)
		return s, 0, ok
	}
	if d.Kind == column.Text && (row.base.Block == nil || row.base.Block.Scalars == nil) {
		doc, err := row.unpack(&r.buf)
		if err != nil {
			return "", 0, false
		}
		text, ok := codec.LookupText(doc, field)
		return text, 0, ok
	}
	v, _, err := row.lookup(field, d, &r.buf)
	if err != nil {
		return "", 0, false
	}
	if v.Type == column.Dictionary {
		return d.Labels[int(v.Number)], int64(v.Number) + 1, true
	}
	return v.Text, 0, v.Type != 0
}

// TextEqual compares dictionary-backed text by key. The second result
// distinguishes a missing column from a different label.
func (r *RowReader) TextEqual(field, target string) (bool, bool) {
	text, key, ok := r.BorrowTextKey(field)
	if key == 0 {
		return text == target && ok, ok
	}
	id, found := r.row.schema[field].IDs[target]
	return found && int64(id+1) == key, true
}

// Integer projections can borrow the whole document until the next Reset.
// Staged edits require field-by-field reads.
func (r *RowReader) integerRow() (codec.IntegerRow, bool) {
	if r.row.hasEdits() {
		return "", false
	}
	doc, err := r.row.unpack(&r.buf)
	return codec.IntegerRow(codec.Borrow(doc)), err == nil && len(doc) > 0
}

func (r *RowReader) readVector[T any](field string) (zero T, ok bool) {
	d := r.row.schema[field]
	if d.Dims <= 0 || r.row.hasEdits() {
		return r.row.read[T](field, &r.buf, false)
	}
	_, packed, err := r.row.lookup(field, d, &r.buf)
	if err != nil || len(packed) == 0 {
		return zero, false
	}
	v := d.Kind.VectorWidth().Packed(packed, d.Dims)
	if _, ok := any(zero).(simd.Packed); ok {
		return native[T](v, true)
	}
	r.vector = v.Decode(r.vector)
	return native[T](r.vector, true)
}

// Only the reader's decompression buffer can be lent to a mutable
// destination. Blocks and uncompressed delta rows belong to the snapshot.
func (r *RowReader) blob(field string, bound bool) (codec.Blob, bool) {
	row := &r.row
	if block := row.base.Block; block != nil && !row.hasEdits() {
		// Only BLOB columns have variable-width offsets in a sealed block.
		c := block.Fields[field]
		if c == nil || len(c.Ends) == 0 {
			return codec.Blob{}, false
		}
		data, ok := c.At(row.base.Slot)
		return codec.Blob{Bytes: data}, ok
	}
	if !bound && row.schema[field].Kind != column.Blob {
		return codec.Blob{}, false
	}
	if row.hasEdits() {
		v, ok := row.field(field, &r.buf)
		return codec.Blob{Bytes: []byte(v.Text)}, ok
	}
	compressed := len(row.payload) > 0 && row.payload[0] != '{' && row.payload[0] != codec.BinaryRowTag
	doc, err := row.unpack(&r.buf)
	if err != nil {
		return codec.Blob{}, false
	}
	data, ok := codec.LookupBlob(doc, row.data, field)
	return codec.Blob{Bytes: data, Private: compressed}, ok
}

// Get reads a field like Row.Get. A returned []float32 is read-only and
// valid only until the next Get or Reset. Other results are owned.
// Get[gjson.Result] shares the last parsed JSON column until Reset.
func (r *RowReader) Get[T any](field string) (T, bool) {
	var zero T
	row := &r.row
	switch any(zero).(type) {
	case string:
		if t := r.text; t != nil && t.name == field {
			return native[T](t.value, t.valid)
		}
	case codec.IntegerRow:
		return native[T](r.integerRow())
	case codec.BoundInteger:
		n, ok := row.read[int64](field, &r.buf, true)
		return native[T](codec.BoundInteger(n), ok)
	case codec.BoundReal:
		n, ok := row.read[float64](field, &r.buf, true)
		return native[T](codec.BoundReal(n), ok)
	case codec.BoundBlob:
		data, ok := r.blob(field, true)
		return native[T](codec.BoundBlob(data), ok)
	case codec.Blob:
		return native[T](r.blob(field, false))
	case []float32, simd.Packed:
		return r.readVector[T](field)
	case gjson.Result:
		return native[T](r.jsonValue(field))
	}
	return row.read[T](field, &r.buf, false)
}

// Keep one parsed document for repeated projections from the same field.
func (r *RowReader) jsonValue(field string) (gjson.Result, bool) {
	if r.doc != nil && r.doc.name == field && field != "" {
		return r.doc.value, true
	}
	c, ok := r.row.field(field, &r.buf)
	switch {
	case !ok || c.Type != column.JSON:
		return gjson.Result{}, false
	case r.doc == nil:
		r.doc = new(jsonField)
	}
	*r.doc = jsonField{field, gjson.Parse(strings.Clone(c.Text))}
	return r.doc.value, true
}

// Project reads a wide projection in one pass over the current row. Columns
// maps field names to distinct positions in dst. Both arguments are borrowed
// for the call. Missing fields are nil and returned values are owned, with
// the same types as Get[any]. Positions outside dst are ignored.
func (r *RowReader) Project(columns map[string]int, dst []any) {
	clear(dst)
	row := &r.row
	if !row.stored() {
		for name, i := range columns {
			if i >= 0 && i < len(dst) {
				dst[i], _ = row.Get[any](name)
			}
		}
		return
	}
	if _, err := row.unpack(&r.buf); err != nil {
		return
	}
	gjson.Parse(codec.Borrow(row.payload)).ForEach(func(key, val gjson.Result) bool {
		i, ok := columns[key.Str]
		if !ok || i < 0 || i >= len(dst) {
			return true
		}
		if v, valid := column.ReadValue(row.schema[key.Str], val, row.data); valid {
			dst[i] = v
		}
		return true
	})
}
