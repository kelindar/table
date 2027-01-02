package table

import (
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"strings"

	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

// Row is a table row. Rows returned by Read, Insert, and Write own their values.
// Rows passed by Each are borrowed and valid only during the range body; use
// Clone to retain one. Copying a Row value can share staged edits; use Clone for
// independent mutation. A Row does not support concurrent use.
// The zero value has no ID or fields and marshals as an empty JSON object.
type Row struct {
	base blocks.Ref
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
func (r Row) ID() string { return r.base.ID }

func (r *Row) ref() *blocks.Ref {
	if r.base.Block == nil {
		return nil
	}
	return &r.base
}

// Clone returns an independent row snapshot that can outlive a scan or store.
// It copies staged edits and shares the immutable payload and schema.
func (r Row) Clone() Row {
	r.embed = nil
	if r.base.Block != nil && r.base.Block.Paged {
		b := &blocks.Block{Fields: make(map[string]*blocks.Values)}
		b.Copy(0, &r.base)
		if row.SealBlock(b, 1, r.schema) {
			r.base = blocks.Ref{ID: r.base.ID, Block: b}
		}
	}
	r.edits = maps.Clone(r.edits)
	return r
}

// Set stages a field edit. Only an Insert or Write callback commits it.
// TEXT takes strings, DATETIME takes time.Time and BOOLEAN takes bool.
// INTEGER accepts integers in the int64 range. REAL takes finite numbers
// exactly representable as float64. BLOB copies a []byte.
// JSON parses []byte or jsontext.Value and marshals other Go values.
// For other fields a jsontext.Value must match the public row JSON format.
// Vectors borrow []float32 for the call.
// Values must be finite and match the declared size. VECTOR32 preserves
// each float32 exactly. Other vector types round on write.
// JSON vectors are base64 strings of packed bytes.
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
	value, ok := column.CellFrom(candidate, definition)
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
	var buf row.Buffer
	return r.read[T](field, &buf, false)
}

func (r *Row) hasEdits() bool {
	return r.editField != "" || r.edits != nil
}

// Sealed blocks own immutable strings. Delta rows may borrow reusable scratch.
func (r *Row) ownedText(s string) string {
	if r.base.Block == nil {
		return strings.Clone(s)
	}
	return s
}

// Direct reads can use the stored representation only before the first edit.
func (r *Row) stored() bool {
	return !r.hasEdits() && len(r.payload) > 0
}

// Decode native scalar types directly. Edits and conversions use the full cell.
func (r *Row) read[T any](field string, buf *row.Buffer, bound bool) (zero T, ok bool) {
	b := r.base.Block
	switch _, boolean := any(zero).(bool); {
	case r.hasEdits():
		return r.convert[T](field, buf)
	case boolean && b != nil && r.schema[field].Kind == column.Boolean:
		v, _, _ := row.Lookup(&r.base, nil, field, definition{Kind: column.Boolean})
		return native[T](v.Integer != 0, v.Type != 0)
	case b != nil && b.Scalars != nil:
		v, _ := row.ColumnCell(&r.base, field, r.schema[field])
		return v.As[T](0)
	}
	doc, err := r.unpack(buf)
	if err != nil {
		return zero, false
	}
	return r.readJSON[T](field, buf, doc, bound)
}

// SQL has already checked the types of bound numeric fields.
func (r *Row) readJSON[T any](field string, buf *row.Buffer, doc []byte, bound bool) (zero T, ok bool) {
	switch any(zero).(type) {
	case string:
		if r.schema[field].Kind != column.Text {
			break
		}
		text, ok := codec.LookupText(doc, field)
		// An index owns its snapshot, but never the decompression buffer.
		if !bound || len(*buf) != 0 {
			text = r.ownedText(text)
		}
		return native[T](text, ok)
	case float64:
		if bound || r.schema[field].Kind == column.Real {
			return native[T](column.ReadReal(codec.Lookup(doc, field)))
		}
	case int64:
		if bound || r.schema[field].Kind == column.Integer {
			return native[T](codec.LookupInteger(doc, field))
		}
	case bool:
		if r.schema[field].Kind == column.Boolean {
			return native[T](column.ReadBool(codec.Lookup(doc, field)))
		}
	}
	return r.convert[T](field, buf)
}

func native[T, V any](value V, ok bool) (T, bool) {
	out, valid := any(value).(T)
	return out, ok && valid
}

func (r *Row) convert[T any](field string, buf *row.Buffer) (zero T, ok bool) {
	value, ok := r.field(field, buf)
	if !ok {
		return zero, false
	}
	return value.As[T](r.schema[field].Dims)
}

// Text results are owned. JSON is borrowed until the next use of buf.
func (r *Row) field(field string, buf *row.Buffer) (cell, bool) {
	switch value, ok := r.edits[field]; {
	case ok:
		return r.schema[field].Resolve(value), true
	case r.editField != "" && r.editField == field:
		return r.schema[field].Resolve(r.editValue), true
	}
	d := r.schema[field]
	v, _, err := r.lookup(field, d, buf)
	if v.Type == column.Text {
		v.Text = r.ownedText(v.Text)
	}
	return d.Resolve(v), err == nil && v.Type != 0
}

func invalidField(field string) error {
	return fmt.Errorf("%w: field %q", ErrInvalidValue, field)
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
