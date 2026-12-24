package table

import (
	"bytes"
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
	"unsafe"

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
	payload       []byte                          // Immutable compressed bytes, replaced with JSON on first access.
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
	var raw []byte
	var err error
	switch {
	case len(r.payload) == 0:
		raw = []byte("{}")
	case r.payload[0] == '{':
		raw = bytes.Clone(r.payload)
	default:
		raw, err = r.decode()
		if err != nil {
			return nil, err
		}
	}
	// Resolve references before applying staged edits. Offsets stay internal.
	if len(r.data) > 0 {
		for id, d := range r.schema {
			if _, staged := r.edits[id]; !d.kind.binary() || staged || id == r.editField {
				continue
			}
			ref := gjson.GetBytes(raw, jsonPath(id))
			if !ref.Exists() {
				continue
			}
			c, ok := storedCell(ref, d, r.data)
			if !ok {
				return nil, ErrInvalidValue
			}
			raw, err = patchRowJSON(raw, id, c)
			if err != nil {
				return nil, err
			}
		}
	}
	for field, value := range r.edits {
		raw, err = patchRowJSON(raw, field, value)
		if err != nil {
			return nil, fmt.Errorf("table: patch row JSON: %w", err)
		}
	}
	if r.editField != "" {
		raw, err = patchRowJSON(raw, r.editField, r.editValue)
		if err != nil {
			return nil, fmt.Errorf("table: patch row JSON: %w", err)
		}
	}
	// Expose dictionary labels while keeping compact IDs in stored rows.
	for id, d := range r.schema {
		if d.kind != dictionaryText {
			continue
		}
		input := gjson.GetBytes(raw, jsonPath(id))
		if !input.Exists() {
			continue
		}
		v, ok := storedCell(input, d, nil)
		if !ok {
			return nil, ErrInvalidValue
		}
		raw, err = patchRowJSON(raw, id, cell{Type: TypeText, Text: d.labels[int(v.Number)]})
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
		switch {
		case !ok || !definition.accepts(value):
			err = invalidField(field)
			return false
		case r.maxValueBytes > 0 && cellBytes(value) > r.maxValueBytes:
			err = ErrTooLarge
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
	switch {
	case !ok || !definition.accepts(value):
		return invalidField(field)
	case r.maxValueBytes > 0 && cellBytes(value) > r.maxValueBytes:
		return ErrTooLarge
	}
	r.stage(field, &value)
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

func cellBytes(value cell) int { return len(value.Text) }

// Get returns field as T. INTEGER supports exact integer conversions, REAL
// supports exact numeric conversions and DATETIME returns time.Time or Unix
// nanoseconds (int64). BLOB returns an owned []byte. JSON returns owned raw
// bytes for []byte or jsontext.Value and decodes into concrete Go types.
// Vectors return an owned []float32. Dictionary values return their string label.
// Missing fields and incompatible or lossy conversions return false.
// The first stored-field access decodes this snapshot; later accesses reuse its JSON.
func (r *Row) Get[T any](field string) (T, bool) {
	value, ok := r.field(field)
	if !ok {
		var zero T
		return zero, false
	}
	if value.Type == dictionaryText {
		value = cell{Type: TypeText, Text: r.schema[field].labels[int(value.Number)]}
	}
	return as[T](value)
}

func (r *Row) field(field string) (cell, bool) {
	switch value, ok := r.edits[field]; {
	case ok:
		return value, true
	case r.editField != "" && r.editField == field:
		return r.editValue, true
	case len(r.payload) > 0:
		definition, ok := r.schema[field]
		if !ok {
			return cell{}, false
		}
		raw, err := r.decode()
		if err != nil {
			return cell{}, false
		}
		value, ok := storedCell(lookupJSON(raw, field), definition, r.data)
		if value.Type == TypeText || value.Type == TypeJSON {
			value.Text = strings.Clone(value.Text)
		}
		return value, ok
	}
	return cell{}, false
}

func (r *Row) decode() ([]byte, error) {
	// JSON objects start with '{'; compressed payloads have a binary version prefix.
	if len(r.payload) > 0 && r.payload[0] != '{' {
		raw, err := decompressRowPayload(r.payload, r.maxRowBytes)
		if err != nil {
			return nil, err
		}
		r.payload, r.data = raw.json, raw.data
	}
	return r.payload, nil
}

// lookupJSON borrows the row buffer. Clone any strings retained by callers.
func lookupJSON(data []byte, field string) gjson.Result {
	raw := unsafe.String(unsafe.SliceData(data), len(data))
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
	if tail[0] == '"' && len(tail) >= 64 {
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
	if d.legacy && value.Type == gjson.String {
		c, ok := binaryJSON(value.String(), d)
		return []byte(c.Text), ok
	}
	span, ok := binaryRange(value, d.size, data)
	if !ok {
		return nil, false
	}
	return data[span.off+span.header : span.off+span.size], true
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

func cellFromGJSON(value gjson.Result, d definition) (cell, bool) {
	kind := d.kind
	if !value.Exists() {
		return cell{}, false
	}
	if d.kind.binary() && value.Type == gjson.String {
		return binaryJSON(value.String(), d)
	}
	switch kind {
	case TypeJSON:
		return jsonCell(value.Raw)
	case TypeInteger:
		if value.Type == gjson.Number {
			n, err := strconv.ParseInt(value.Raw, 10, 64)
			return cell{Type: kind, Integer: n}, err == nil
		}
		return cell{}, false
	case TypeBoolean:
		if value.Type == gjson.True || value.Type == gjson.False {
			return cellFrom(value.Bool(), d)
		}
		return cell{}, false
	case TypeText, dictionaryText:
		if value.Type != gjson.String {
			return cell{}, false
		}
		if kind == TypeText {
			return cell{Type: kind, Text: value.Str}, true
		}
		return cellFrom(value.Str, d)
	case TypeReal:
		if value.Type != gjson.Number {
			return cell{}, false
		}
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return cell{}, false
		}
		return cell{Type: kind, Number: number}, true
	case TypeDateTime:
		if value.Type != gjson.String {
			return cell{}, false
		}
		date, err := time.Parse(time.RFC3339Nano, value.String())
		if err != nil {
			return cell{}, false
		}
		return cellFrom(date, d)
	default:
		return cell{}, false
	}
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
		var n int64
		if b {
			n = 1
		}
		return cell{Type: kind, Integer: n}, ok
	case TypeBlob:
		b, ok := input.([]byte)
		return cell{Type: kind, Text: string(b)}, ok
	case dictionaryText:
		if label, ok := input.(string); ok {
			index, exists := d.ids[label]
			return cell{Type: kind, Number: float64(index)}, exists
		}
	case TypeVector8, TypeVector16, TypeVector32:
		return encodeVector(input, d)
	case TypeText:
		if value, ok := input.(string); ok {
			return cell{Type: kind, Text: value}, true
		}
	case TypeReal:
		if value, ok := numberValue(input); ok {
			return cell{Type: kind, Number: value}, true
		}
	case TypeDateTime:
		if value, ok := input.(time.Time); ok {
			nanos := value.UnixNano()
			if time.Unix(0, nanos).Equal(value) {
				return cell{Type: kind, Integer: nanos}, true
			}
		}
	}
	return cell{}, false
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
		return cellFrom(value, d)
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

func as[T any](value cell) (T, bool) {
	var zero T
	if value.Type == TypeJSON {
		return jsonAs[T](value.Text)
	}
	if value.Type == TypeInteger {
		if v, ok := integerAs[T](value.Integer); ok {
			return v, true
		}
	}
	switch any(zero).(type) {
	case bool:
		if value.Type == TypeBoolean {
			return any(value.Integer == 1).(T), true
		}
	case []byte:
		if value.Type == TypeBlob {
			return any([]byte(value.Text)).(T), true
		}
	case string:
		if value.Type == TypeText {
			return any(value.Text).(T), true
		}
	case []float32, simd.Packed:
		switch value.Type {
		case TypeVector8, TypeVector16, TypeVector32:
			if _, ok := any(zero).(simd.Packed); ok {
				return any(packedVector(value.Type, []byte(value.Text))).(T), true
			}
			return any(decodeVector(value)).(T), true
		}
	case float64:
		if value.Type == TypeReal {
			return any(value.Number).(T), true
		}
	case int64:
		switch value.Type {
		case TypeDateTime:
			return any(value.Integer).(T), true
		case TypeReal:
			return numberAs[T](value.Number)
		}
	case int, int8, int16, int32, uint, uint8, uint16, uint32, uint64, float32:
		if value.Type == TypeReal {
			return numberAs[T](value.Number)
		}
	case time.Time:
		if value.Type == TypeDateTime {
			return any(time.Unix(0, value.Integer).UTC()).(T), true
		}
	case jsontext.Value:
		if value.Type.binary() {
			return any(jsontext.Value(simd.Base64JSON(value.Text))).(T), true
		}
		if raw, err := jsonv2.Marshal(dynamicValue(value)); err == nil {
			return any(jsontext.Value(raw)).(T), true
		}
	case nil:
		result, ok := dynamicValue(value).(T)
		return result, ok
	}
	return zero, false
}

func numberAs[T any](value float64) (T, bool) {
	var zero T
	switch any(zero).(type) {
	case float32:
		converted := float32(value)
		return any(converted).(T), float64(converted) == value
	case int:
		converted, ok := signedNumber(value, strconv.IntSize)
		return any(int(converted)).(T), ok
	case int8:
		converted, ok := signedNumber(value, 8)
		return any(int8(converted)).(T), ok
	case int16:
		converted, ok := signedNumber(value, 16)
		return any(int16(converted)).(T), ok
	case int32:
		converted, ok := signedNumber(value, 32)
		return any(int32(converted)).(T), ok
	case int64:
		converted, ok := signedNumber(value, 64)
		return any(converted).(T), ok
	case uint:
		converted, ok := unsignedNumber(value, strconv.IntSize)
		return any(uint(converted)).(T), ok
	case uint8:
		converted, ok := unsignedNumber(value, 8)
		return any(uint8(converted)).(T), ok
	case uint16:
		converted, ok := unsignedNumber(value, 16)
		return any(uint16(converted)).(T), ok
	case uint32:
		converted, ok := unsignedNumber(value, 32)
		return any(uint32(converted)).(T), ok
	case uint64:
		converted, ok := unsignedNumber(value, 64)
		return any(converted).(T), ok
	default:
		return zero, false
	}
}

func signedNumber(value float64, bits int) (int64, bool) {
	limit := math.Ldexp(1, bits-1)
	if math.Trunc(value) != value || value < -limit || value >= limit {
		return 0, false
	}
	return int64(value), true
}

func unsignedNumber(value float64, bits int) (uint64, bool) {
	if math.Trunc(value) != value || value < 0 || value >= math.Ldexp(1, bits) {
		return 0, false
	}
	return uint64(value), true
}

func dynamicValue(value cell) any {
	switch value.Type {
	case TypeInteger:
		return value.Integer
	case TypeBoolean:
		return value.Integer == 1
	case TypeBlob:
		return []byte(value.Text)
	case TypeJSON:
		return jsontext.Value(value.Text)
	case TypeVector8, TypeVector16, TypeVector32:
		return decodeVector(value)
	case TypeText:
		return value.Text
	case TypeReal:
		return value.Number
	case TypeDateTime:
		return time.Unix(0, value.Integer).UTC()
	default:
		return nil
	}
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
		for {
			if err := ctx.Err(); err != nil {
				yield(Row{}, err)
				return
			}
			t.mu.RLock()
			if t.records != nil {
				t.touch()
				break
			}
			t.mu.RUnlock()
			if err := t.ensureActive(ctx); err != nil {
				yield(Row{}, err)
				return
			}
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
	if row.editField != "" || row.edits != nil || len(row.payload) == 0 || d.kind != TypeText && d.kind != dictionaryText {
		s, ok := row.Get[string](field)
		return s, 0, ok
	}
	if row.payload[0] != '{' {
		raw, err := r.buf.unpack(row.payload, row.maxRowBytes)
		if err != nil {
			return "", 0, false
		}
		row.payload, row.data = raw.json, raw.data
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

// Get reads a field like Row.Get. A returned []float32 is read-only and
// valid only until the next Get or Reset. Other results are owned.
// Get[gjson.Result] shares the last parsed JSON column until Reset.
func (r *RowReader) Get[T any](field string) (T, bool) {
	var zero T
	row := &r.row
	if row.editField != "" || row.edits != nil || len(row.payload) == 0 {
		if _, ok := any(zero).(gjson.Result); ok {
			if row.schema[field].kind != TypeJSON {
				return zero, false
			}
			c, ok := row.field(field)
			if !ok {
				return zero, false
			}
			v, ok := any(gjson.Parse(c.Text)).(T)
			return v, ok
		}
		return row.Get[T](field)
	}
	if row.payload[0] != '{' {
		raw, err := r.buf.unpack(row.payload, row.maxRowBytes)
		if err != nil {
			return zero, false
		}
		row.payload, row.data = raw.json, raw.data
	}
	switch any(zero).(type) {
	case gjson.Result:
		if row.schema[field].kind != TypeJSON {
			return zero, false
		}
		if r.doc == nil {
			r.doc = new(jsonField)
		}
		if r.doc.name != field {
			raw := lookupJSON(row.payload, field)
			if !raw.Exists() {
				return zero, false
			}
			*r.doc = jsonField{field, gjson.Parse(strings.Clone(raw.Raw))}
		}
		v, ok := any(r.doc.value).(T)
		return v, ok
	case string:
		if row.schema[field].kind != TypeText {
			return row.Get[T](field)
		}
		// Keep the result valid across reuse of the row buffer.
		input := lookupJSON(row.payload, field)
		if input.Type != gjson.String {
			return zero, false
		}
		return any(strings.Clone(input.Str)).(T), true
	case float64, int64:
		kind := row.schema[field].kind
		if kind != TypeReal && kind != TypeInteger {
			return row.Get[T](field)
		}
		input := lookupJSON(row.payload, field)
		if input.Type != gjson.Number {
			return zero, false
		}
		if kind == TypeInteger {
			if _, ok := any(zero).(int64); !ok {
				return zero, false
			}
			n, err := strconv.ParseInt(input.Raw, 10, 64)
			return any(n).(T), err == nil
		}
		if math.IsInf(input.Num, 0) || math.IsNaN(input.Num) {
			return zero, false
		}
		if _, ok := any(zero).(int64); ok {
			return numberAs[T](input.Num)
		}
		return any(input.Num).(T), true
	case []float32, simd.Packed:
		d := row.schema[field]
		if d.dims == 0 {
			return row.Get[T](field)
		}
		input := lookupJSON(row.payload, field)
		if !input.Exists() {
			return zero, false
		}
		packed, ok := binaryField(input, d, row.data)
		if !ok {
			return zero, false
		}
		if _, ok := any(zero).(simd.Packed); ok {
			return any(packedVector(d.kind, packed)).(T), true
		}
		if cap(r.vector) < d.dims {
			r.vector = make([]float32, d.dims)
		}
		r.vector = r.vector[:d.dims]
		packedVector(d.kind, packed).Unpack(r.vector)
		return any(r.vector).(T), true
	}
	return row.Get[T](field)
}

// Project reads a wide projection in one pass over the current row. Columns
// maps field names to distinct positions in dst. Both arguments are borrowed
// for the call. Missing fields are nil and returned values are owned, with
// the same types as Get[any]. Positions outside dst are ignored.
func (r *RowReader) Project(columns map[string]int, dst []any) {
	clear(dst)
	row := &r.row
	if row.editField != "" || row.edits != nil || len(row.payload) == 0 {
		for name, i := range columns {
			if i >= 0 && i < len(dst) {
				dst[i], _ = row.Get[any](name)
			}
		}
		return
	}
	if row.payload[0] != '{' {
		raw, err := r.buf.unpack(row.payload, row.maxRowBytes)
		if err != nil {
			return
		}
		row.payload, row.data = raw.json, raw.data
	}
	raw := unsafe.String(unsafe.SliceData(row.payload), len(row.payload))
	gjson.Parse(raw).ForEach(func(key, val gjson.Result) bool {
		i, ok := columns[key.Str]
		if !ok || i < 0 || i >= len(dst) {
			return true
		}
		d := row.schema[key.Str]
		v, ok := storedCell(val, d, row.data)
		if !ok {
			return true
		}
		switch v.Type {
		case dictionaryText:
			dst[i] = d.labels[int(v.Number)]
		case TypeText:
			dst[i] = strings.Clone(v.Text)
		default:
			dst[i] = dynamicValue(v)
		}
		return true
	})
}
