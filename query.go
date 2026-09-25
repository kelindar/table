package table

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"iter"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Row is a table row. Rows returned by Read and Write own their values. Rows
// passed by Each are borrowed and valid only during the range body.
type Row struct {
	id             string
	fields         map[string]rowField
	state          recordState
	payload        []byte
	schema         map[string]Field
	maxValueBytes  int
	maxObjectBytes int64
}

type rowField struct {
	value   cell
	changed bool
}

// ID returns the stable row ID.
func (r Row) ID() string { return r.id }

// MarshalJSON returns the row's schema values as a JSON object. The row keeps
// its compressed payload opaque until a caller asks for its values.
func (r Row) MarshalJSON() ([]byte, error) {
	if len(r.payload) > 0 {
		raw, err := decompressRowPayload(r.payload, r.maxObjectBytes)
		if err != nil {
			return nil, err
		}
		if len(r.fields) == 0 {
			return raw, nil
		}
		options := &sjson.Options{Optimistic: true, ReplaceInPlace: true}
		for field, value := range r.fields {
			raw, err = sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value.value), options)
			if err != nil {
				return nil, fmt.Errorf("table: patch row JSON: %w", err)
			}
		}
		return raw, nil
	}
	values := make(map[string]any, len(r.state.Fields)+len(r.fields))
	for field, value := range r.state.Fields {
		values[field] = dynamicValue(value.Value)
	}
	for field, value := range r.fields {
		values[field] = dynamicValue(value.value)
	}
	return jsonv2.Marshal(values)
}

// UnmarshalJSON stages schema-validated JSON field values on the row. It is
// intended for use inside Write; the table still owns the eventual commit.
func (r *Row) UnmarshalJSON(data []byte) error {
	if len(r.schema) == 0 {
		return ErrInvalidSchema
	}
	raw := jsontext.Value(data)
	if !raw.IsValid() || raw.Kind() != '{' {
		return ErrInvalidValue
	}
	fields := make(map[string]rowField, len(r.fields))
	if len(r.payload) == 0 {
		for field, value := range r.state.Fields {
			fields[field] = rowField{value: value.Value}
		}
	}
	for field, value := range r.fields {
		fields[field] = value
	}
	var err error
	var previous []byte
	gjson.ParseBytes(data).ForEach(func(key, input gjson.Result) bool {
		field := key.String()
		definition, ok := r.schema[field]
		if !ok {
			err = invalidField(field)
			return false
		}
		value, ok := cellFromGJSON(input, definition.Type)
		if !ok {
			err = invalidField(field)
			return false
		}
		if r.maxValueBytes > 0 && cellBytes(value) > r.maxValueBytes {
			err = ErrTooLarge
			return false
		}
		changed := true
		if current, exists := r.fields[field]; exists {
			changed = current.changed || current.value != value
		} else if current, exists := r.state.Fields[field]; exists {
			changed = current.Value != value
		} else if len(r.payload) > 0 {
			if previous == nil {
				previous, err = decompressRowPayload(r.payload, r.maxObjectBytes)
				if err != nil {
					return false
				}
			}
			current, exists := cellFromGJSON(gjson.GetBytes(previous, jsonPath(field)), definition.Type)
			changed = !exists || current != value
		}
		fields[field] = rowField{value: value, changed: changed}
		return true
	})
	if err != nil {
		return err
	}
	r.fields = fields
	return nil
}

// Set changes one field. Text and select fields take string, number fields take
// numeric Go values, and date fields take time.Time. Integers must be exactly
// representable as float64. A jsontext.Value may be used for matching JSON
// scalars; arrays, objects, and null are not table values.
func (r *Row) Set[T any](field string, input T) error {
	definition, ok := r.schema[field]
	if !ok {
		return invalidField(field)
	}
	value, ok := cellFrom(any(input), definition.Type)
	if !ok {
		return invalidField(field)
	}
	if r.maxValueBytes > 0 && cellBytes(value) > r.maxValueBytes {
		return ErrTooLarge
	}
	fields := r.mutableFields()
	fields[field] = rowField{value: value, changed: true}
	return nil
}

func (r *Row) mutableFields() map[string]rowField {
	if r.fields == nil {
		r.fields = make(map[string]rowField)
		if len(r.payload) == 0 {
			for field, stamped := range r.state.Fields {
				r.fields[field] = rowField{value: stamped.Value}
			}
		}
	}
	return r.fields
}

func cellBytes(value cell) int {
	switch value.Type {
	case TypeText:
		return len(value.Text)
	case TypeSelect:
		return len(value.Select)
	default:
		return 0
	}
}

// Get returns field as T. Numbers can be read as float64 or an exact built-in
// numeric type; dates can be read as time.Time or Unix nanoseconds (int64).
// Missing fields and incompatible or lossy conversions return false.
func (r Row) Get[T any](field string) (T, bool) {
	value, ok := r.field(field)
	if !ok {
		var zero T
		return zero, false
	}
	return as[T](value)
}

func (r Row) field(field string) (cell, bool) {
	if value, ok := r.fields[field]; ok {
		return value.value, true
	}
	if len(r.payload) > 0 {
		definition, ok := r.schema[field]
		if !ok {
			return cell{}, false
		}
		raw, err := decompressRowPayload(r.payload, r.maxObjectBytes)
		if err != nil {
			return cell{}, false
		}
		value := gjson.GetBytes(raw, jsonPath(field))
		return cellFromGJSON(value, definition.Type)
	}
	stamped, ok := r.state.Fields[field]
	if !ok {
		return cell{}, false
	}
	return stamped.Value, true
}

func jsonPath(field string) string {
	if !strings.ContainsAny(field, `\.:*?`) {
		return field
	}
	var path strings.Builder
	path.Grow(len(field))
	for _, char := range field {
		switch char {
		case '\\', '.', ':', '*', '?':
			path.WriteByte('\\')
		}
		path.WriteRune(char)
	}
	return path.String()
}

func cellFromGJSON(value gjson.Result, kind Type) (cell, bool) {
	if !value.Exists() {
		return cell{}, false
	}
	switch kind {
	case TypeText, TypeSelect:
		if value.Type != gjson.String {
			return cell{}, false
		}
		if kind == TypeText {
			return cell{Type: kind, Text: value.String()}, true
		}
		return cell{Type: kind, Select: value.String()}, true
	case TypeNumber:
		if value.Type != gjson.Number {
			return cell{}, false
		}
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return cell{}, false
		}
		return cell{Type: kind, Number: number}, true
	case TypeDate:
		if value.Type != gjson.String {
			return cell{}, false
		}
		date, err := time.Parse(time.RFC3339Nano, value.String())
		if err != nil {
			return cell{}, false
		}
		return cellFrom(date, kind)
	default:
		return cell{}, false
	}
}

func cellFrom(input any, kind Type) (cell, bool) {
	if raw, ok := input.(jsontext.Value); ok {
		return cellFromJSON(raw, kind)
	}

	switch kind {
	case TypeText:
		if value, ok := input.(string); ok {
			return cell{Type: kind, Text: value}, true
		}
	case TypeSelect:
		if value, ok := input.(string); ok {
			return cell{Type: kind, Select: value}, true
		}
	case TypeNumber:
		if value, ok := numberValue(input); ok {
			return cell{Type: kind, Number: value}, true
		}
	case TypeDate:
		if value, ok := input.(time.Time); ok {
			nanos := value.UnixNano()
			if time.Unix(0, nanos).Equal(value) {
				return cell{Type: kind, Date: nanos}, true
			}
		}
	}
	return cell{}, false
}

func cellFromJSON(raw jsontext.Value, kind Type) (cell, bool) {
	if !raw.IsValid() || raw.Kind() == 'n' {
		return cell{}, false
	}
	switch kind {
	case TypeText, TypeSelect:
		var value string
		if jsonv2.Unmarshal(raw, &value) != nil {
			return cell{}, false
		}
		if kind == TypeText {
			return cell{Type: kind, Text: value}, true
		}
		return cell{Type: kind, Select: value}, true
	case TypeNumber:
		var value float64
		if jsonv2.Unmarshal(raw, &value) != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return cell{}, false
		}
		return cell{Type: kind, Number: value}, true
	case TypeDate:
		var value time.Time
		if jsonv2.Unmarshal(raw, &value) != nil {
			return cell{}, false
		}
		nanos := value.UnixNano()
		if !time.Unix(0, nanos).Equal(value) {
			return cell{}, false
		}
		return cell{Type: kind, Date: nanos}, true
	default:
		return cell{}, false
	}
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
	switch any(zero).(type) {
	case string:
		switch value.Type {
		case TypeText:
			return any(value.Text).(T), true
		case TypeSelect:
			return any(value.Select).(T), true
		}
	case float64:
		if value.Type == TypeNumber {
			return any(value.Number).(T), true
		}
	case int64:
		switch value.Type {
		case TypeDate:
			return any(value.Date).(T), true
		case TypeNumber:
			return numberAs[T](value.Number)
		}
	case int, int8, int16, int32, uint, uint8, uint16, uint32, uint64, float32:
		if value.Type == TypeNumber {
			return numberAs[T](value.Number)
		}
	case time.Time:
		if value.Type == TypeDate {
			return any(time.Unix(0, value.Date).UTC()).(T), true
		}
	case jsontext.Value:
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
	case TypeText:
		return value.Text
	case TypeNumber:
		return value.Number
	case TypeDate:
		return time.Unix(0, value.Date).UTC()
	case TypeSelect:
		return value.Select
	default:
		return nil
	}
}

func invalidField(field string) error {
	return fmt.Errorf("%w: field %q", ErrInvalidValue, field)
}

// Each iterates visible rows without allocating a snapshot. Each row is valid
// only during the range body. The iterator holds the table read lock while the
// body runs; keep it short and do not mutate the table there. Cancellation
// stops iteration; check ctx.Err after the loop to distinguish cancellation.
func (t *Table) Each(ctx context.Context) iter.Seq[Row] {
	return func(yield func(Row) bool) {
		if err := ctx.Err(); err != nil {
			return
		}
		t.mu.RLock()
		defer t.mu.RUnlock()
		for id, state := range t.records {
			if !state.Exists {
				continue
			}
			if !yield(Row{id: id, state: state, payload: t.payloads[id], schema: t.fields, maxValueBytes: t.options.MaxValueBytes, maxObjectBytes: t.options.MaxObjectBytes}) {
				return
			}
			if err := ctx.Err(); err != nil {
				return
			}
		}
	}
}
