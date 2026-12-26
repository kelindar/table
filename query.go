package table

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"iter"
	"maps"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
)

// Row is a table row. Rows returned by Read, Insert, and Write own their values.
// Rows passed by Each are borrowed and valid only during the range body; use
// Clone to retain one. Copying a Row value can share staged edits; use Clone for
// independent mutation. A Row does not support concurrent use.
// The zero value has no ID or fields and marshals as an empty JSON object.
type Row struct {
	base *blocks.Ref
	id   string
	// A single staged field stays inline until another field is set.
	editField     string
	editValue     cell
	edits         map[string]cell                 // Staged edits; unchanged values stay in payload.
	payload       []byte                          // Immutable delta or compressed frame.
	data          []byte                          // Immutable binary section after first access.
	embed         func(string) ([]float32, error) // Only bound during Insert and Write callbacks.
	schema        fields
	maxValueBytes int
}

// ID returns the stable row ID.
func (r Row) ID() string { return r.id }

// Clone returns an independent row snapshot that can outlive a scan or store.
// It copies staged edits and shares the immutable payload and schema.
func (r Row) Clone() Row {
	r.embed = nil
	r.edits = maps.Clone(r.edits)
	return r
}

// MarshalJSON returns the row's schema values as a JSON object with owned bytes.
func (r Row) MarshalJSON() ([]byte, error) {
	doc := rowPayload{data: r.data}
	if err := doc.loadRecord(recordState{Base: r.base, Payload: r.payload}, r.schema); err != nil {
		return nil, err
	}
	raw := doc.json
	var err error
	for field, value := range edits(r.editField, r.editValue, r.edits) {
		raw, err = patchRowJSON(raw, field, r.schema[field].Resolve(value))
		if err != nil {
			return nil, fmt.Errorf("table: patch row JSON: %w", err)
		}
	}

	// Staged values already use their external form. Expand only the
	// remaining stored dictionary indices and binary offsets.
	for id, d := range r.schema {
		if d.Kind != column.Dictionary && (len(doc.data) == 0 || !d.Kind.Binary()) {
			continue
		}
		if _, staged := r.edits[id]; staged || id == r.editField {
			continue
		}
		input := codec.Lookup(raw, id)
		if !input.Exists() {
			continue
		}
		v, ok := storedCell(input, d, doc.data)
		if !ok {
			return nil, ErrInvalidValue
		}
		raw, err = patchRowJSON(raw, id, d.Resolve(v))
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
	var buf rowBuffer
	visit := func(field string, input gjson.Result) bool {
		definition, ok := r.schema[field]
		if !ok {
			err = invalidField(field)
			return false
		}
		value, ok := cellFromGJSON(input, definition)
		if err = next.validate(field, definition, value, ok); err != nil {
			return false
		}
		_, staged := next.edits[field]
		staged = staged || next.editField != "" && next.editField == field
		if !staged {
			var current cell
			current, _, err = next.lookup(field, definition, &buf)
			if err != nil {
				return false
			}
			if current == value {
				return true
			}
		}
		next.stage(field, &value)
		return true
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

// Set stages a field edit. Only an Insert or Write callback commits it.
// TEXT takes strings, DATETIME takes time.Time and BOOLEAN takes bool.
// INTEGER accepts integers in the int64 range. REAL takes finite numbers
// exactly representable as float64. BLOB copies a []byte.
// JSON parses []byte or jsontext.Value and marshals other Go values.
// For other fields a jsontext.Value must match the public row JSON format.
// Vectors borrow []float32 for the call.
// Values must be finite and match the declared size. VECTOR8 and VECTOR16
// round on write. JSON vectors are base64 strings of packed bytes.
// WithEmbedder also accepts a string on a vector field inside Insert or Write.
// Embedding runs synchronously under the writer lock with the write context.
// A jsontext.Value is borrowed only for this call.
func (r *Row) Set[T any](field string, input T) error {
	definition, ok := r.schema[field]
	if !ok {
		return invalidField(field)
	}
	var candidate any = input
	if text, isText := candidate.(string); isText && definition.Dims > 0 && r.embed != nil {
		v, err := r.embed(text)
		if err != nil {
			return err
		}
		candidate = v
	}
	value, ok := cellFrom(candidate, definition)
	if err := r.validate(field, definition, value, ok); err != nil {
		return err
	}
	r.stage(field, &value)
	return nil
}

func (r *Row) validate(field string, d definition, value cell, ok bool) error {
	switch {
	case !ok || !d.Accepts(value):
		return invalidField(field)
	case r.maxValueBytes > 0 && len(value.Text) > r.maxValueBytes:
		return ErrTooLarge
	}
	return nil
}

// stage borrows value until return; staged cells belong to the row.
func (r *Row) stage(field string, value *cell) {
	switch {
	case r.edits != nil:
		r.edits[field] = *value
	case r.editField == "" || r.editField == field:
		r.editField = field
		r.editValue = *value
	default:
		r.edits = map[string]cell{r.editField: r.editValue, field: *value}
		r.editField = ""
		r.editValue = cell{}
	}
}

// Get returns field as T. INTEGER supports exact integer conversions, REAL
// supports exact numeric conversions and DATETIME returns time.Time or Unix
// nanoseconds (int64). BLOB returns an owned []byte. JSON returns owned raw
// bytes for []byte or jsontext.Value and decodes into concrete Go types.
// Vectors return an owned []float32. Dictionary values return their string label.
// Missing fields and incompatible or lossy conversions return false.
// Sealed rows read scalars from _row and use indexes for booleans.
// Blobs and vectors read directly from their packed columns.
func (r *Row) Get[T any](field string) (T, bool) {
	var buf rowBuffer
	return r.read[T](field, &buf)
}

// Direct reads can use the stored representation only before the first edit.
func (r *Row) stored() bool {
	return r.editField == "" && r.edits == nil && len(r.payload) > 0
}

// Decode native scalar types directly. Edits and conversions use the full cell.
func (r *Row) read[T any](field string, buf *rowBuffer) (zero T, ok bool) {
	if r.editField != "" || r.edits != nil {
		return r.convert[T](field, buf)
	}
	doc, err := r.unpack(buf)
	if err != nil {
		return zero, false
	}
	switch any(zero).(type) {
	case string:
		if r.schema[field].Kind == column.Text {
			input := codec.Lookup(doc, field)
			if r.base == nil {
				input.Str = strings.Clone(input.Str)
			}
			return native[T](input.Str, input.Type == gjson.String)
		}
	case float64:
		if r.schema[field].Kind == column.Real {
			return native[T](readReal(codec.Lookup(doc, field)))
		}
	case int64:
		if r.schema[field].Kind == column.Integer {
			return native[T](readInteger(codec.Lookup(doc, field)))
		}
	case bool:
		if r.base == nil && r.schema[field].Kind == column.Boolean {
			return native[T](readBool(codec.Lookup(doc, field)))
		}
	}
	return r.convert[T](field, buf)
}

func native[T any, V string | float64 | int64 | bool](value V, ok bool) (T, bool) {
	out, valid := any(value).(T)
	return out, ok && valid
}

func (r *Row) convert[T any](field string, buf *rowBuffer) (zero T, ok bool) {
	value, ok := r.field(field, buf)
	if !ok {
		return zero, false
	}
	return value.As[T]()
}

// Text results are owned. JSON is borrowed until the next use of buf.
func (r *Row) field(field string, buf *rowBuffer) (cell, bool) {
	switch value, ok := r.edits[field]; {
	case ok:
		return r.schema[field].Resolve(value), true
	case r.editField != "" && r.editField == field:
		return r.schema[field].Resolve(r.editValue), true
	}
	d := r.schema[field]
	v, _, err := r.lookup(field, d, buf)
	if v.Type == column.Text && r.base == nil {
		v.Text = strings.Clone(v.Text)
	}
	return d.Resolve(v), err == nil && v.Type != 0
}

// lookup borrows a stored cell and, for vectors, its packed bytes.
// The zero cell denotes a missing field. A row keeps its unpacked data until reset.
func (r *Row) lookup(field string, d definition, buf *rowBuffer) (cell, []byte, error) {
	if r.base != nil {
		if d.Kind == column.Boolean {
			if masks := r.base.Block.Bools[field]; masks != nil {
				for bit := range masks {
					if masks[bit].Contains(r.base.Slot) {
						return cell{Type: column.Boolean, Integer: int64(bit)}, nil, nil
					}
				}
			}
			return cell{}, nil, nil
		}
		v, data := columnCell(r.base, field, d)
		return v, data, nil
	}
	raw, err := r.unpack(buf)
	if err != nil {
		return cell{}, nil, err
	}
	input := codec.Lookup(raw, field)
	if !input.Exists() {
		return cell{}, nil, nil
	}
	if d.Dims > 0 {
		if data, ok := binaryField(input, d, r.data); ok {
			return cell{Type: d.Kind, Text: codec.Borrow(data)}, data, nil
		}
	} else if v, ok := storedCell(input, d, r.data); ok {
		return v, nil, nil
	}
	return cell{}, nil, invalidField(field)
}

func (r *Row) unpack(buf *rowBuffer) ([]byte, error) {
	if r.base != nil {
		doc, _ := r.base.Block.Row.At(r.base.Slot)
		return doc, nil
	}
	// Delta rows are unpacked at most once per snapshot.
	if len(r.payload) > 0 && r.payload[0] != '{' {
		raw, err := buf.cached(r.payload)
		if err != nil {
			return nil, err
		}
		r.payload, r.data = raw.json, raw.data
	}
	return r.payload, nil
}

func binaryField(value gjson.Result, d definition, data []byte) ([]byte, bool) {
	if d.Kind == column.Vector32 && d.Stored != "" && value.Type == gjson.String {
		c, ok := binaryJSON(value.String(), d)
		return []byte(c.Text), ok
	}
	span, ok := codec.BinaryRange(value, d.Size, data)
	if !ok {
		return nil, false
	}
	return data[span.Offset+span.Header : span.Offset+span.Size], true
}

// A row buffer can be reused on the next read. Return owned text
// and resolve dictionary codes against the immutable schema labels.
func readCell(d definition, input gjson.Result, data []byte) (cell, bool) {
	c, ok := storedCell(input, d, data)
	if c.Type == column.Text {
		c.Text = strings.Clone(c.Text)
	}
	return d.Resolve(c), ok
}

func storedCell(value gjson.Result, d definition, data []byte) (cell, bool) {
	if d.Kind.Binary() {
		raw, ok := binaryField(value, d, data)
		return cell{Type: d.Kind, Text: string(raw)}, ok
	}
	if d.Kind == column.JSON {
		return cell{Type: column.JSON, Text: value.Raw}, value.Exists()
	}
	if d.Kind == column.Dictionary {
		n := value.Float()
		if value.Type != gjson.Number || !d.ValidIndex(n) {
			return cell{}, false
		}
		return cell{Type: column.Dictionary, Number: n}, true
	}
	return cellFromGJSON(value, d)
}

func readReal(input gjson.Result) (float64, bool) {
	if input.Type != gjson.Number {
		return 0, false
	}
	return finite(input.Num)
}

func readInteger(input gjson.Result) (int64, bool) {
	if input.Type != gjson.Number {
		return 0, false
	}
	n, err := strconv.ParseInt(input.Raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func readBool(input gjson.Result) (bool, bool) {
	return input.Type == gjson.True, input.Type == gjson.True || input.Type == gjson.False
}

func cellFromGJSON(value gjson.Result, d definition) (cell, bool) {
	switch {
	case d.Kind == column.JSON:
		text, ok := codec.NormalizeJSON(value.Raw)
		return cell{Type: column.JSON, Text: text}, ok
	case d.Kind == column.Integer:
		n, ok := readInteger(value)
		return cell{Type: column.Integer, Integer: n}, ok
	case d.Kind == column.Real:
		n, ok := readReal(value)
		return cell{Type: column.Real, Number: n}, ok
	case d.Kind == column.Boolean:
		return boolCell(readBool(value))
	case value.Type != gjson.String:
		return cell{}, false
	case d.Kind.Binary():
		return binaryJSON(value.Str, d)
	case d.Kind == column.Text, d.Kind == column.Dictionary:
		return d.TextCell(value.Str)
	case d.Kind == column.DateTime:
		date, err := time.Parse(time.RFC3339Nano, value.Str)
		if err == nil {
			return column.DateCell(date)
		}
	}
	return cell{}, false
}

func cellFrom(input any, d definition) (cell, bool) {
	kind := d.Kind
	if kind == column.JSON {
		text, ok := codec.EncodeJSON(input)
		return cell{Type: column.JSON, Text: text}, ok
	}
	if raw, ok := input.(jsontext.Value); ok {
		return cellFromJSON(raw, d)
	}

	switch kind {
	case column.Integer:
		n, ok := codec.Integer(input)
		return cell{Type: kind, Integer: n}, ok
	case column.Boolean:
		b, ok := input.(bool)
		return boolCell(b, ok)
	case column.Blob:
		b, ok := input.([]byte)
		return cell{Type: kind, Text: string(b)}, ok
	case column.Text, column.Dictionary:
		if label, ok := input.(string); ok {
			return d.TextCell(label)
		}
	case column.Vector8, column.Vector16, column.Vector32:
		text, ok := kind.VectorWidth().Encode(input, d.Dims)
		return cell{Type: kind, Text: text}, ok
	case column.Real:
		value, ok := numberValue(input)
		return cell{Type: kind, Number: value}, ok
	case column.DateTime:
		if value, ok := input.(time.Time); ok {
			return column.DateCell(value)
		}
	}
	return cell{}, false
}

func boolCell(value, ok bool) (cell, bool) {
	c := cell{Type: column.Boolean}
	if value {
		c.Integer = 1
	}
	return c, ok
}

func cellFromJSON(raw jsontext.Value, d definition) (cell, bool) {
	switch {
	case !raw.IsValid() || raw.Kind() == 'n':
		return cell{}, false
	case d.Kind != column.DateTime:
		return cellFromGJSON(gjson.ParseBytes(raw), d)
	}

	// JSON date decoding rejects timestamps accepted by time.Parse.
	var value time.Time
	if jsonv2.Unmarshal(raw, &value) == nil {
		return column.DateCell(value)
	}
	return cell{}, false
}

func numberValue(input any) (float64, bool) {
	switch value := input.(type) {
	case float64:
		return finite(value)
	case float32:
		return finite(float64(value))
	case int:
		return exactInt(int64(value))
	case int8:
		return float64(value), true
	case int16:
		return float64(value), true
	case int32:
		return float64(value), true
	case int64:
		return exactInt(value)
	case uint:
		return exactUint(uint64(value))
	case uint8:
		return float64(value), true
	case uint16:
		return float64(value), true
	case uint32:
		return float64(value), true
	case uint64:
		return exactUint(value)
	default:
		return 0, false
	}
}

func finite(value float64) (float64, bool) {
	return value, !math.IsNaN(value) && !math.IsInf(value, 0)
}

func exactInt(value int64) (float64, bool) {
	converted := float64(value)
	return converted, converted >= -0x1p63 && converted < 0x1p63 && int64(converted) == value
}

func exactUint(value uint64) (float64, bool) {
	converted := float64(value)
	return converted, converted < 0x1p64 && uint64(converted) == value
}

func invalidField(field string) error {
	return fmt.Errorf("%w: field %q", ErrInvalidValue, field)
}

// Each iterates visible rows in unspecified order without allocating a snapshot.
// Each row is borrowed and valid only during the range body. The iterator holds
// the table read lock while the body runs; keep it short and do not call table
// or store operations there. Use Row.Clone to retain a row. Cancellation or a
// failed load yields one zero Row with an error, then stops. After Store.Close
// starts, loaded tables remain scannable; sleeping tables yield ErrClosed.
// Breaking the loop stops without an error.
func (t *Table) Each(ctx context.Context) iter.Seq2[Row, error] {
	return t.each(ctx, "", 0)
}

// Boolean Find intersects the matching slots with visibility. Pending
// rows still go through the ordinary match predicate.
func (t *Table) each(ctx context.Context, field string, bit int) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
			yield(Row{}, err)
			return
		}
		defer t.mu.RUnlock()
		if len(t.records) == 0 {
			return
		}
		row := t.row("", nil)
		complete := t.visitRows(field, bit, func(id string, base *blocks.Ref, payload []byte) bool {
			if err := ctx.Err(); err != nil {
				yield(Row{}, err)
				return false
			}
			row.id, row.base, row.payload = id, base, payload
			return yield(row, nil)
		})
		if err := ctx.Err(); complete && err != nil {
			yield(Row{}, err)
		}
	}
}

func (t *Table) visitRows(field string, bit int, visit func(string, *blocks.Ref, []byte) bool) bool {
	if t.columns.delta == nil {
		for id, r := range t.records {
			if r.Exists && !visit(id, r.Base, r.Payload) {
				return false
			}
		}
		return true
	}
	for b, p := range t.columns.pages {
		if !p.scan(b, field, bit, visit) {
			return false
		}
	}
	for id := range t.columns.delta {
		r := t.records[id]
		if r.Exists && !visit(id, r.Base, r.Payload) {
			return false
		}
	}
	return true
}

func (p *liveBlock) scan(b *blocks.Block, field string, bit int, visit func(string, *blocks.Ref, []byte) bool) bool {
	matches := p.visible
	if field != "" {
		masks := b.Bools[field]
		if masks == nil {
			return true
		}
		matches = masks[bit]
	}
	for word := range min(len(p.visible), len(matches)) {
		for mask := p.visible[word] & matches[word]; mask != 0; mask &= mask - 1 {
			ref := p.slots[word*64+bits.TrailingZeros64(mask)]
			if !visit(ref.ID, ref, nil) {
				return false
			}
		}
	}
	return true
}

// RowReader reuses decompression and vector buffers across rows in a scan.
// The zero value is ready for use. Do not copy a reader after first use or
// share it between goroutines.
type RowReader struct {
	row    Row
	buf    rowBuffer
	vector []float32
	doc    *jsonField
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

// ID returns the current row ID.
func (r *RowReader) ID() string { return r.row.id }

// BorrowText returns a text field valid until the next Reset. Use Get[string]
// to keep the string beyond the current row.
func (r *RowReader) BorrowText(field string) (string, bool) {
	s, _, ok := r.BorrowTextKey(field)
	return s, ok
}

// BorrowTextKey also returns a one-based dictionary key, or zero for
// plain text. Keys are local to a column. Text is borrowed until Reset.
func (r *RowReader) BorrowTextKey(field string) (string, int64, bool) {
	row := &r.row
	d := row.schema[field]
	if row.edits != nil || row.editField != "" || d.Kind != column.Text && d.Kind != column.Dictionary {
		s, ok := row.Get[string](field)
		return s, 0, ok
	}
	v, _, err := row.lookup(field, d, &r.buf)
	if err != nil || v.Type == 0 {
		return "", 0, false
	}
	if v.Type == column.Dictionary {
		return d.Labels[int(v.Number)], int64(v.Number) + 1, true
	}
	return v.Text, 0, true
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

func (r *RowReader) readVector[T any](field string, d definition) (zero T, ok bool) {
	_, packed, err := r.row.lookup(field, d, &r.buf)
	if err != nil || len(packed) == 0 {
		return zero, false
	}
	v := d.Kind.VectorWidth().Packed(packed)
	if _, ok := any(zero).(simd.Packed); ok {
		out, ok := any(v).(T)
		return out, ok
	}
	if cap(r.vector) < d.Dims {
		r.vector = make([]float32, d.Dims)
	}
	r.vector = r.vector[:d.Dims]
	v.Unpack(r.vector)
	out, ok := any(r.vector).(T)
	return out, ok
}

// Get reads a field like Row.Get. A returned []float32 is read-only and
// valid only until the next Get or Reset. Other results are owned.
// Get[gjson.Result] shares the last parsed JSON column until Reset.
func (r *RowReader) Get[T any](field string) (T, bool) {
	var zero T
	row := &r.row
	switch any(zero).(type) {
	case []float32, simd.Packed:
		d := row.schema[field]
		if d.Dims > 0 && row.edits == nil && row.editField == "" {
			return r.readVector[T](field, d)
		}
	case gjson.Result:
		if r.doc == nil || r.doc.name != field || field == "" {
			c, ok := row.field(field, &r.buf)
			switch {
			case !ok || c.Type != column.JSON:
				return zero, false
			case r.doc == nil:
				r.doc = new(jsonField)
			}
			*r.doc = jsonField{field, gjson.Parse(strings.Clone(c.Text))}
		}
		v, ok := any(r.doc.value).(T)
		return v, ok
	}
	return row.read[T](field, &r.buf)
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
		if v, valid := readCell(row.schema[key.Str], val, row.data); valid {
			dst[i] = v.Value()
		}
		return true
	})
}
