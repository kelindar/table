package checkpoint

import (
	"encoding/json/jsontext"
	"errors"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

// ErrInvalidSegment reports invalid checkpoint or segment contents.
var ErrInvalidSegment = errors.New("table: invalid segment")

// ValidateHeader checks schema identity, segment coverage and the clock bound.
func ValidateHeader(c codec.Checkpoint, hash uint64) error {
	if c.SchemaHash != hash {
		return ErrInvalidSegment
	}
	if err := ValidateCoverage(c.Coverage); err != nil {
		return err
	}
	switch {
	case c.MaxClock.Physical == 0:
		if c.MaxClock != (codec.Stamp{}) || len(c.Records) != 0 {
			return ErrInvalidSegment
		}
	case !c.MaxClock.Valid():
		return ErrInvalidSegment
	}
	return nil
}

// ValidateCoverage sorts the checkpoint's owned list and rejects duplicates.
func ValidateCoverage(names []string) error {
	slices.Sort(names)
	for i, name := range names {
		id, ok := strings.CutSuffix(name, ".bin")
		if !ok || !identity.Valid(id) || i > 0 && names[i-1] == name {
			return ErrInvalidSegment
		}
	}
	return nil
}

// ValidRecord checks the ID and existence stamp shared by both storage layouts.
func ValidRecord(id string, r codec.Record, clock codec.Stamp) bool {
	return identity.Valid(id) && r.Existence.Valid() && !r.Existence.Newer(clock)
}

// ValidateRows checks frames and optionally caches small scalar rows in place.
// The caller owns the record map and has already validated the header.
func ValidateRows(c codec.Checkpoint, defs map[string]schema.Definition, maxRowBytes int64, maxValueBytes int, mode row.Mode) error {
	var buf row.Buffer
	for id, record := range c.Records {
		switch {
		case !ValidRecord(id, record, c.MaxClock):
			return ErrInvalidSegment
		case record.Base != nil:
			// Already validated on load. Field edits detach the immutable slot.
			continue
		case len(record.Payload) == 0 && len(record.Fields) == 0:
			continue
		}
		raw, err := buf.Unpack(record.Payload, maxRowBytes)
		if err != nil || !validFields(raw, record.Fields, c.MaxClock, defs, maxValueBytes) {
			return ErrInvalidSegment
		}
		if mode == row.CacheRows && len(raw.Data) == 0 && len(raw.JSON) <= max(row.InlineLimit, len(record.Payload)) {
			// One scratch buffer serves the entire shard.
			record.Payload = slices.Clone(raw.JSON)
			c.Records[id] = record
		}
	}
	return nil
}

func validFields(raw row.Payload, fields map[string]codec.Stamp, clock codec.Stamp, defs map[string]schema.Definition, maxBytes int) bool {
	if !jsontext.Value(raw.JSON).IsValid() {
		return false
	}
	valid, count := true, 0
	var spans []codec.Span
	gjson.Parse(codec.Borrow(raw.JSON)).ForEach(func(key, input gjson.Result) bool {
		field := key.String()
		marker := fields[field]
		d := defs[field]
		value, ok := schema.StoredCell(input, d, raw.Data)
		if !ok || !marker.Valid() || marker.Newer(clock) || !schema.ValidValue(d, value, maxBytes) {
			valid = false
			return false
		}
		if d.Kind.Binary() && input.Type == gjson.Number {
			span, ok := codec.BinaryRange(input, d.Size, raw.Data)
			if !ok {
				valid = false
				return false
			}
			spans = append(spans, span)
		}
		count++
		return true
	})
	return valid && count == len(fields) && codec.Covers(spans, len(raw.Data))
}

// MergeRecord patches only winning fields. Incoming storage stays immutable.
// The caller owns current.Fields, which changes only after all patches succeed.
func MergeRecord(current, incoming codec.Record, defs map[string]schema.Definition) (codec.Record, error) {
	payload, err := mergePayload(current, incoming, defs)
	if err != nil {
		return codec.Record{}, err
	}
	if payload != nil {
		current.Payload = payload
		current.Base = nil
		if current.Fields == nil {
			current.Fields = make(map[string]codec.Stamp, len(incoming.Fields))
		}
		for field, marker := range incoming.Fields {
			if marker.Newer(current.Fields[field]) {
				current.Fields[field] = marker
			}
		}
	}
	if incoming.Existence.Newer(current.Existence) {
		current.Exists, current.Existence = incoming.Exists, incoming.Existence
	}
	return current, nil
}

// Decode lazily so an existence-only update or a stale row needs no buffers.
func mergePayload(current, incoming codec.Record, defs map[string]schema.Definition) ([]byte, error) {
	var raw, source row.Payload
	for field, marker := range incoming.Fields {
		if old, ok := current.Fields[field]; ok && !marker.Newer(old) {
			continue
		}
		value, ok := mergeValue(incoming, &source, field, defs[field])
		if !ok {
			return nil, ErrInvalidSegment
		}
		if err := raw.LoadRecord(current, defs); err != nil {
			return nil, err
		}
		if err := raw.Patch(field, value, defs); err != nil {
			return nil, err
		}
	}
	if raw.JSON == nil {
		return nil, nil
	}
	return raw.Freeze(row.KeepFrames), nil
}

// Preserve scalar literals from legacy frames, including dictionary codes.
// Packed values need their bytes so Patch can relocate their offsets.
func mergeValue(incoming codec.Record, source *row.Payload, field string, d schema.Definition) (schema.Cell, bool) {
	if incoming.Base == nil && source.JSON == nil {
		var buf row.Buffer
		raw, err := buf.Cached(incoming.Payload)
		if err != nil {
			return schema.Cell{}, false
		}
		*source = raw
	}
	if incoming.Base == nil && !d.Kind.Binary() {
		d.Kind = schema.JSON
	}
	value, _, ok := row.Lookup(incoming.Base, source, field, d)
	return value, ok && value.Type != 0
}
