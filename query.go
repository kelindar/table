package table

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"iter"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
)

// Row is a table row. Rows returned by Read, Insert, and Write own their values.
// Rows passed by Each are borrowed and valid only during the range body; use
// Clone to retain one. Copying a Row value can share staged edits; use Clone for
// independent mutation. A Row does not support concurrent use.
// The zero value has no ID or fields and marshals as an empty JSON object.
type Row struct {
	id string
	// A single staged field stays inline until another field is set.
	editField     string
	editValue     cell
	edits         map[string]cell                 // Staged edits; unchanged values stay in payload.
	payload       []byte                          // Immutable JSON or compressed bytes decoded on first access.
	data          []byte                          // Immutable binary section after first access.
	embed         func(string) ([]float32, error) // Only bound during Insert and Write callbacks.
	schema        fields
	maxValueBytes int
	maxRowBytes   int64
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
// The row keeps its compressed payload opaque until a caller asks for its values.
func (r Row) MarshalJSON() ([]byte, error) {
	doc := rowPayload{data: r.data}
	if err := doc.load(r.payload, r.maxRowBytes); err != nil {
		return nil, err
	}
	raw := doc.json
	var err error
	for field, value := range edits(r.editField, r.editValue, r.edits) {
		raw, err = patchRowJSON(raw, field, r.schema[field].resolve(value))
		if err != nil {
			return nil, fmt.Errorf("table: patch row JSON: %w", err)
		}
	}

	// Staged values already use their external form. Expand only the
	// remaining stored dictionary indices and binary offsets.
	for id, d := range r.schema {
		if d.kind != dictionaryText && (len(doc.data) == 0 || !d.kind.binary()) {
			continue
		}
		if _, staged := r.edits[id]; staged || id == r.editField {
			continue
		}
		input := lookupJSON(raw, id)
		if !input.Exists() {
			continue
		}
		v, ok := storedCell(input, d, doc.data)
		if !ok {
			return nil, ErrInvalidValue
		}
		raw, err = patchRowJSON(raw, id, d.resolve(v))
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
	var previous []byte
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
		if !staged && len(r.payload) > 0 {
			if previous == nil {
				previous, err = next.decode()
				if err != nil {
					return false
				}
			}
			current, exists := storedCell(lookupJSON(previous, field), definition, next.data)
			if exists && current == value {
				return true
			}
		}
		next.stage(field, &value)
		return true
	}
	if !visitCompact(data, visit) {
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
	if text, isText := candidate.(string); isText && definition.dims > 0 && r.embed != nil {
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
	case !ok || !d.accepts(value):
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
// The first stored-field access decodes this snapshot; later accesses reuse its JSON.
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
	if !r.stored() {
		return r.convert[T](field, buf)
	}
	if _, err := r.unpack(buf); err != nil {
		return zero, false
	}
	switch any(zero).(type) {
	case string:
		if r.schema[field].kind == TypeText {
			input := lookupJSON(r.payload, field)
			return native[T](strings.Clone(input.Str), input.Type == gjson.String)
		}
	case float64:
		if r.schema[field].kind == TypeReal {
			return native[T](readReal(lookupJSON(r.payload, field)))
		}
	case int64:
		if r.schema[field].kind == TypeInteger {
			return native[T](readInteger(lookupJSON(r.payload, field)))
		}
	case bool:
		if r.schema[field].kind == TypeBoolean {
			return native[T](readBool(lookupJSON(r.payload, field)))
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
	return as[T](value)
}

// Resolve the wire index only when exposing the cell to a caller.
func (d definition) resolve(value cell) cell {
	if value.Type == dictionaryText {
		return cell{Type: TypeText, Text: d.labels[int(value.Number)]}
	}
	return value
}

// Text results are owned. JSON is borrowed until the next use of buf.
func (r *Row) field(field string, buf *rowBuffer) (cell, bool) {
	switch value, ok := r.edits[field]; {
	case ok:
		return r.schema[field].resolve(value), true
	case r.editField != "" && r.editField == field:
		return r.schema[field].resolve(r.editValue), true
	case len(r.payload) > 0:
		definition, ok := r.schema[field]
		if !ok {
			return cell{}, false
		}
		raw, err := r.unpack(buf)
		if err != nil {
			return cell{}, false
		}
		return definition.read(lookupJSON(raw, field), r.data)
	}
	return cell{}, false
}

func (r *Row) decode() ([]byte, error) {
	var buf rowBuffer
	return r.unpack(&buf)
}

func (r *Row) unpack(buf *rowBuffer) ([]byte, error) {
	// JSON objects start with '{'; compressed payloads have a binary version prefix.
	if len(r.payload) > 0 && r.payload[0] != '{' {
		raw, err := buf.unpack(r.payload, r.maxRowBytes)
		if err != nil {
			return nil, err
		}
		r.payload, r.data = raw.json, raw.data
	}
	return r.payload, nil
}

// lookupJSON borrows the row buffer. Clone any strings retained by callers.
func lookupJSON(data []byte, field string) gjson.Result {
	raw := borrowJSON(data)
	off := simd.FieldOffset(raw, field)
	if off == 0 {
		return gjson.Get(raw, jsonPath(field))
	}
	tail := raw[off:]
	// Parse consumes the entire suffix for containers, so use a bounded lookup.
	if tail[0] <= ' ' || tail[0] == '{' || tail[0] == '[' {
		return gjson.Get(raw, jsonPath(field))
	}
	return parseScalar(tail, off)
}

// parseScalar reads the first validated scalar in tail.
func parseScalar(tail string, off int) gjson.Result {
	switch {
	// Up to 15 decimal digits always fit exactly in float64. Leave signed
	// numbers (including -0), fractions and exponents to the JSON parser.
	case tail[0] >= '0' && tail[0] <= '9':
		var n int64
		i := 0
		for i < len(tail) && i < 15 && tail[i] >= '0' && tail[i] <= '9' {
			n = n*10 + int64(tail[i]-'0')
			i++
		}
		if i == len(tail) || tail[i] == ',' || tail[i] == '}' {
			return gjson.Result{Type: gjson.Number, Raw: tail[:i], Num: float64(n), Index: off}
		}
	case tail[0] == '"':
		if v, ok := readString(tail, off); ok {
			return v
		}
	}
	value := gjson.Parse(tail)
	value.Index = off
	return value
}

func jsonPath(field string) string {
	path := gjson.Escape(field)
	// SJSON treats a leading colon as a force-string-key marker.
	if len(path) > 0 && path[0] == ':' {
		return "\\" + path
	}
	return path
}

func binaryField(value gjson.Result, d definition, data []byte) ([]byte, bool) {
	if d.kind == TypeVector32 && d.stored != "" && value.Type == gjson.String {
		c, ok := binaryJSON(value.String(), d)
		return []byte(c.Text), ok
	}
	span, ok := binaryRange(value, d.size, data)
	if !ok {
		return nil, false
	}
	return data[span.off+span.header : span.off+span.size], true
}

// A row buffer can be reused on the next read. Return owned text
// and resolve dictionary codes against the immutable schema labels.
func (d definition) read(input gjson.Result, data []byte) (cell, bool) {
	c, ok := storedCell(input, d, data)
	if c.Type == TypeText {
		c.Text = strings.Clone(c.Text)
	}
	return d.resolve(c), ok
}

func storedCell(value gjson.Result, d definition, data []byte) (cell, bool) {
	if d.kind.binary() {
		raw, ok := binaryField(value, d, data)
		return cell{Type: d.kind, Text: string(raw)}, ok
	}
	if d.kind == TypeJSON {
		return cell{Type: TypeJSON, Text: value.Raw}, value.Exists()
	}
	if d.kind == dictionaryText {
		n := value.Float()
		if value.Type != gjson.Number || !d.validIndex(n) {
			return cell{}, false
		}
		return cell{Type: dictionaryText, Number: n}, true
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
	case d.kind == TypeJSON:
		return jsonCell(value.Raw)
	case d.kind == TypeInteger:
		n, ok := readInteger(value)
		return cell{Type: TypeInteger, Integer: n}, ok
	case d.kind == TypeReal:
		n, ok := readReal(value)
		return cell{Type: TypeReal, Number: n}, ok
	case d.kind == TypeBoolean:
		return boolCell(readBool(value))
	case value.Type != gjson.String:
		return cell{}, false
	case d.kind.binary():
		return binaryJSON(value.Str, d)
	case d.kind == TypeText, d.kind == dictionaryText:
		return d.textCell(value.Str)
	case d.kind == TypeDateTime:
		date, err := time.Parse(time.RFC3339Nano, value.Str)
		if err == nil {
			return dateCell(date)
		}
	}
	return cell{}, false
}

func cellFrom(input any, d definition) (cell, bool) {
	kind := d.kind
	if kind == TypeJSON {
		return jsonInput(input)
	}
	if raw, ok := input.(jsontext.Value); ok {
		return cellFromJSON(raw, d)
	}

	switch kind {
	case TypeInteger:
		n, ok := integerValue(input)
		return cell{Type: kind, Integer: n}, ok
	case TypeBoolean:
		b, ok := input.(bool)
		return boolCell(b, ok)
	case TypeBlob:
		b, ok := input.([]byte)
		return cell{Type: kind, Text: string(b)}, ok
	case TypeText, dictionaryText:
		if label, ok := input.(string); ok {
			return d.textCell(label)
		}
	case TypeVector8, TypeVector16, TypeVector32:
		return encodeVector(input, d)
	case TypeReal:
		value, ok := numberValue(input)
		return cell{Type: kind, Number: value}, ok
	case TypeDateTime:
		if value, ok := input.(time.Time); ok {
			return dateCell(value)
		}
	}
	return cell{}, false
}

func boolCell(value, ok bool) (cell, bool) {
	c := cell{Type: TypeBoolean}
	if value {
		c.Integer = 1
	}
	return c, ok
}

func (d definition) textCell(value string) (cell, bool) {
	if d.kind == TypeText {
		return cell{Type: TypeText, Text: value}, true
	}
	index, ok := d.ids[value]
	return cell{Type: dictionaryText, Number: float64(index)}, ok
}

func dateCell(t time.Time) (cell, bool) {
	n := t.UnixNano()
	return cell{Type: TypeDateTime, Integer: n}, time.Unix(0, n).Equal(t)
}

func cellFromJSON(raw jsontext.Value, d definition) (cell, bool) {
	switch {
	case !raw.IsValid() || raw.Kind() == 'n':
		return cell{}, false
	case d.kind != TypeDateTime:
		return cellFromGJSON(gjson.ParseBytes(raw), d)
	}

	// JSON date decoding rejects timestamps accepted by time.Parse.
	var value time.Time
	if jsonv2.Unmarshal(raw, &value) == nil {
		return dateCell(value)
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

// Convert to the requested representation, including the native Go
// value for interface destinations.
func as[T any](value cell) (out T, ok bool) {
	switch _, raw := any(out).(jsontext.Value); {
	case value.Type == TypeJSON:
		return jsonAs[T](value.Text)
	case value.Type.binary():
		return binaryAs[T](value)
	case raw:
		data, err := jsonv2.Marshal(dynamicValue(value))
		out, ok = any(jsontext.Value(data)).(T)
		return out, ok && err == nil
	case value.Type == TypeInteger:
		return integerAs[T](value.Integer)
	case value.Type == TypeReal:
		if n, ok := any(value.Number).(T); ok {
			return n, true
		}
		return numberAs[T](value.Number)
	case value.Type == TypeDateTime:
		if _, nanos := any(out).(int64); nanos {
			out, ok = any(value.Integer).(T)
			return out, ok
		}
		out, ok = any(time.Unix(0, value.Integer).UTC()).(T)
	case value.Type == TypeBoolean:
		out, ok = any(value.Integer == 1).(T)
	case value.Type == TypeText:
		out, ok = any(value.Text).(T)
	}
	return out, ok
}

// Return packed bytes for JSON, decoded vectors for ordinary reads.
func binaryAs[T any](value cell) (out T, ok bool) {
	if _, raw := any(out).(jsontext.Value); raw {
		out, ok = any(jsontext.Value(simd.Base64JSON(value.Text))).(T)
		return out, ok
	}
	if value.Type == TypeBlob {
		switch any(out).(type) {
		case []byte, nil:
			out, ok = any([]byte(value.Text)).(T)
		}
		return out, ok
	}
	switch any(out).(type) {
	case simd.Packed:
		out, ok = any(packedVector(value.Type, []byte(value.Text))).(T)
	case []float32, nil:
		out, ok = any(decodeVector(value)).(T)
	}
	return out, ok
}

func numberAs[T any](value float64) (out T, ok bool) {
	switch any(out).(type) {
	case float32:
		n := float32(value)
		out, ok = any(n).(T)
		return out, ok && float64(n) == value
	case uint:
		n, valid := unsignedNumber(value, strconv.IntSize)
		out, ok = any(uint(n)).(T)
		return out, ok && valid
	case uint64:
		n, valid := unsignedNumber(value, 64)
		out, ok = any(n).(T)
		return out, ok && valid
	case int, int8, int16, int32, int64, uint8, uint16, uint32:
		// All smaller integer destinations fit through a signed 64-bit value.
		if value >= -0x1p63 && value < 0x1p63 && math.Trunc(value) == value {
			return integerAs[T](int64(value))
		}
	}
	return out, ok
}

func unsignedNumber(value float64, bits int) (uint64, bool) {
	if math.Trunc(value) != value || value < 0 || value >= math.Ldexp(1, bits) {
		return 0, false
	}
	return uint64(value), true
}

func dynamicValue(value cell) any {
	v, _ := as[any](value)
	return v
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
	return func(yield func(Row, error) bool) {
		if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
			yield(Row{}, err)
			return
		}
		defer t.mu.RUnlock()
		for id, record := range t.records {
			if err := ctx.Err(); err != nil {
				yield(Row{}, err)
				return
			}
			if !record.Exists {
				continue
			}
			if !yield(t.row(id, record.Payload), nil) {
				return
			}
		}
		if err := ctx.Err(); err != nil {
			yield(Row{}, err)
		}
	}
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
	if !row.stored() || d.kind != TypeText && d.kind != dictionaryText {
		s, ok := row.Get[string](field)
		return s, 0, ok
	}
	if _, err := row.unpack(&r.buf); err != nil {
		return "", 0, false
	}
	input := lookupJSON(row.payload, field)
	if d.kind == dictionaryText {
		if input.Type != gjson.Number || !d.validIndex(input.Num) {
			return "", 0, false
		}
		i := int(input.Num)
		return d.labels[i], int64(i + 1), true
	}
	return input.Str, 0, input.Type == gjson.String
}

// TextEqual compares dictionary-backed text by key. The second result
// distinguishes a missing column from a different label.
func (r *RowReader) TextEqual(field, target string) (bool, bool) {
	text, key, ok := r.BorrowTextKey(field)
	if key == 0 {
		return text == target && ok, ok
	}
	id, found := r.row.schema[field].ids[target]
	return found && int64(id+1) == key, true
}

func (r *RowReader) readVector[T any](field string, d definition) (zero T, ok bool) {
	if _, err := r.row.unpack(&r.buf); err != nil {
		return zero, false
	}
	input := lookupJSON(r.row.payload, field)
	packed, ok := binaryField(input, d, r.row.data)
	if !ok {
		return zero, false
	}
	v := packedVector(d.kind, packed)
	if _, ok := any(zero).(simd.Packed); ok {
		out, ok := any(v).(T)
		return out, ok
	}
	if cap(r.vector) < d.dims {
		r.vector = make([]float32, d.dims)
	}
	r.vector = r.vector[:d.dims]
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
		if d.dims > 0 && row.stored() {
			return r.readVector[T](field, d)
		}
	case gjson.Result:
		if r.doc == nil || r.doc.name != field || field == "" {
			c, ok := row.field(field, &r.buf)
			switch {
			case !ok || c.Type != TypeJSON:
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
	gjson.Parse(borrowJSON(row.payload)).ForEach(func(key, val gjson.Result) bool {
		i, ok := columns[key.Str]
		if !ok || i < 0 || i >= len(dst) {
			return true
		}
		if v, valid := row.schema[key.Str].read(val, row.data); valid {
			dst[i] = dynamicValue(v)
		}
		return true
	})
}
