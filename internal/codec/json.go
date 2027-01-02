package codec

import (
	"encoding/json/jsontext"
	"math"
	"slices"
	"strings"
	"unsafe"

	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Borrow is a read-only view for scanning. Copy any strings that
// outlive the input, including keys and values returned by gjson.
func Borrow(data []byte) string {
	return unsafe.String(unsafe.SliceData(data), len(data))
}

// compactField holds byte offsets in a flat object, excluding the key
// quotes and including the value quotes. It retains no input bytes.
type compactField struct {
	key, start, end int
	plain           bool
}

// scanCompact validates a flat object with plain keys and scalar values.
// Zero asks the general parser to handle the entire input.
// Bound the duplicate-key search by the size of the caller's scratch array.
func scanCompact(data []byte, fields []compactField) int {
	if len(data) < 7 || data[0] != '{' || data[len(data)-1] != '}' {
		return 0
	}
	raw := Borrow(data)
	n := 0
	for pos := 1; pos < len(data)-1; {
		if n == len(fields) || data[pos] != '"' {
			return 0
		}
		key := pos + 1
		start := valueStart(raw, key, fields[:n])
		if start == 0 {
			return 0
		}
		end, plain := valueEnd(data, raw, start)
		if end == 0 {
			return 0
		}
		fields[n] = compactField{key, start, end, plain}
		n++
		if end == len(data)-1 {
			return n
		}
		if data[end] != ',' {
			return 0
		}
		pos = end + 1
	}
	return 0
}

// valueStart skips a plain, unique key and its colon.
func valueStart(raw string, key int, previous []compactField) int {
	length := strings.IndexByte(raw[key:], '"')
	if length <= 0 {
		return 0
	}
	end := key + length
	if end+2 >= len(raw)-1 || raw[end+1] != ':' || !simd.PlainJSON(raw[key:end]) {
		return 0
	}
	for _, prev := range previous {
		if raw[key:end] == raw[prev.key:prev.start-2] {
			return 0
		}
	}
	return end + 2
}

// Plain strings and small integers need no second pass. Validate all
// other tokens with jsontext before handing the document to the caller.
func valueEnd(data []byte, raw string, start int) (int, bool) {
	end := len(raw) - 1
	switch raw[start] {
	case '"':
		i := strings.IndexByte(raw[start+1:], '"')
		if i < 0 {
			return 0, false
		}
		end = start + i + 2
		if simd.PlainJSON(raw[start+1 : end-1]) {
			return end, true
		}
		if raw[end-2] == '\\' {
			end = start + len(gjson.Parse(raw[start:]).Raw)
		}
	case 't', 'f', 'n', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if i := strings.IndexByte(raw[start:end], ','); i >= 0 {
			end = start + i
		}
		if _, ok := ParseInteger(raw[start:end]); ok {
			return end, false
		}
	default:
		return 0, false
	}
	if end >= len(data) || !jsontext.Value(data[start:end]).IsValid() {
		return 0, false
	}
	return end, false
}

// ObjectLen validates the object and counts its fields, returning -1 on invalid input.
func ObjectLen(doc []byte) int {
	var fields [8]compactField
	if n := scanCompact(doc, fields[:]); n > 0 {
		return n
	}
	if jsontext.Value(doc).Kind() != '{' || !jsontext.Value(doc).IsValid() {
		return -1
	}
	n := 0
	gjson.Parse(Borrow(doc)).ForEach(func(_, _ gjson.Result) bool {
		n++
		return true
	})
	return n
}

// VisitCompact copies the validated document once. Staged field names and
// strings can share that immutable copy after UnmarshalJSON returns.
func VisitCompact(data []byte, visit func(string, gjson.Result) bool) bool {
	var fields [8]compactField
	n := scanCompact(data, fields[:])
	if n == 0 {
		return false
	}
	doc := string(data)
	for _, f := range fields[:n] {
		raw := doc[f.start:f.end]
		var v gjson.Result
		if f.plain {
			v = gjson.Result{Type: gjson.String, Raw: raw, Str: raw[1 : len(raw)-1]}
		} else {
			v = parseScalar(raw, 0)
		}
		if !visit(doc[f.key:f.start-2], v) {
			break
		}
	}
	return true
}

var escapes = [256]string{'n': "\n", 'r': "\r", 't': "\t", 'b': "\b", 'f': "\f", '"': "\"", '/': "/", '\\': "\\"}

// Borrow plain strings and decode a single escape with one allocation.
// GJSON handles Unicode, escaped quotes and multiple escapes.
func readString(tail string) (string, int) {
	s, _, closed := strings.Cut(tail[1:], "\"")
	if !closed {
		return "", 0
	}
	before, after, escaped := strings.Cut(s, "\\")
	if !escaped {
		return s, len(s) + 2
	}
	if len(after) > 0 && escapes[after[0]] != "" && !strings.Contains(after[1:], "\\") {
		return before + escapes[after[0]] + after[1:], len(s) + 2
	}
	v := gjson.Parse(tail)
	return v.Str, len(v.Raw)
}

// LookupText borrows the string in a validated row. Fall back for escaped
// keys, Unicode escapes and noncompact objects.
func LookupText(data []byte, field string) (string, bool) {
	raw := Borrow(data)
	if off := simd.FieldOffset(raw, field); off != 0 && raw[off] == '"' {
		s, n := readString(raw[off:])
		return s, n > 0
	}
	v := gjson.Get(raw, Path(field))
	return v.Str, v.Type == gjson.String
}

// BoundInteger marks an INTEGER column checked by the SQL binder.
type BoundInteger int64

// BoundReal marks a REAL column checked by the SQL binder.
type BoundReal float64

// LookupInteger reads a signed decimal directly from a validated row.
// Escaped keys and noncompact documents use the regular path lookup.
func LookupInteger(data []byte, field string) (int64, bool) {
	raw := Borrow(data)
	off := simd.FieldOffset(raw, field)
	if off == 0 || raw[off] <= ' ' {
		v := gjson.Get(raw, Path(field))
		if v.Type != gjson.Number {
			return 0, false
		}
		return ParseInteger(v.Raw)
	}
	raw = raw[off:]
	if n, ok := singleDigit(raw); ok {
		return n, true
	}
	n, size := decimal(raw)
	return n, size != 0
}

// IntegerRow borrows a compact JSON object for a single scan step.
type IntegerRow string

// Decode matches up to three quoted keys in any order. The caller
// must ignore the output and use ordinary lookup on a mismatch.
func (r IntegerRow) Decode(fields []string, out *[3]int64) bool {
	if len(fields) > len(out) {
		return false
	}
	raw := string(r)
	var seen uint
next:
	for range fields {
		if len(raw) < 6 || (raw[0] != '{' && raw[0] != ',') {
			return false
		}
		raw = raw[1:]
		for i, field := range fields {
			if len(field) < 2 || raw[1] != field[1] || !strings.HasPrefix(raw, field) {
				continue
			}
			seen |= 1 << i
			raw = raw[len(field):]
			if n, ok := singleDigit(raw); ok {
				out[i], raw = n, raw[1:]
				continue next
			}
			n, size := decimal(raw)
			if size == 0 {
				return false
			}
			out[i], raw = n, raw[size:]
			continue next
		}
		return false
	}
	return seen == 1<<len(fields)-1
}

// ParseInteger requires the entire token to be a signed decimal.
func ParseInteger(raw string) (int64, bool) {
	n, i := decimal(raw)
	if i == 0 || i != len(raw) {
		return 0, false
	}
	return n, true
}

// Keep common small group keys in the caller's scan loop.
func singleDigit(s string) (int64, bool) {
	if len(s) < 2 {
		return 0, false
	}
	d := s[0] - '0'
	return int64(d), d <= 9 && (s[1] == ',' || s[1] == '}')
}

// Every 19-digit magnitude fits in uint64, including abs(MinInt64).
// Check the signed bound just once after accumulating the digits.
func decimal(s string) (int64, int) {
	start := 0
	if strings.HasPrefix(s, "-") {
		start = 1
	}
	var n uint64
	i := start
	for end := min(len(s), start+19); i < end; i++ {
		d := s[i] - '0'
		if d > 9 {
			break
		}
		n = n*10 + uint64(d)
	}
	switch {
	case i < len(s) && s[i] != ',' && s[i] != '}' && s[i] > ' ':
		return 0, 0
	case i == start || i > start+1 && s[start] == '0':
		return 0, 0
	case start != 0 && n <= 1<<63:
		return -int64(n), i
	case n <= math.MaxInt64:
		return int64(n), i
	default:
		return 0, 0
	}
}

// Lookup borrows the row buffer. Clone any strings retained by callers.
func Lookup(data []byte, field string) gjson.Result {
	raw := Borrow(data)
	off := simd.FieldOffset(raw, field)
	// Parse consumes the entire suffix for containers, so use a bounded lookup.
	if off == 0 || raw[off] <= ' ' || raw[off] == '{' || raw[off] == '[' {
		return gjson.Get(raw, Path(field))
	}
	return parseScalar(raw[off:], off)
}

// parseScalar reads the first validated scalar in tail.
func parseScalar(tail string, off int) gjson.Result {
	switch {
	case tail[0] >= '0' && tail[0] <= '9':
		var n uint64
		i := 0
		for i < len(tail) && i < 19 && tail[i]-'0' <= 9 {
			n = n*10 + uint64(tail[i]-'0')
			i++
		}
		if i == len(tail) || tail[i] == ',' || tail[i] == '}' {
			return gjson.Result{Type: gjson.Number, Raw: tail[:i], Num: float64(n), Index: off}
		}
	case tail[0] == '"':
		s, n := readString(tail)
		return gjson.Result{Type: gjson.String, Str: s, Raw: tail[:n], Index: off}
	}
	value := gjson.Parse(tail)
	value.Index = off
	return value
}

// Path escapes a literal field name for GJSON and SJSON.
func Path(field string) string {
	path := gjson.Escape(field)
	// SJSON treats a leading colon as a force-string-key marker.
	if len(path) > 0 && path[0] == ':' {
		return "\\" + path
	}
	return path
}

// Resize moves the suffix of an owned row before replacing a field.
// The two ranges can overlap when the length changes.
func Resize(raw []byte, end, delta int) []byte {
	size := len(raw) + delta
	if delta > 0 {
		raw = slices.Grow(raw, delta)[:size]
	}
	copy(raw[end+delta:], raw[end:])
	return raw[:size]
}

// SetText replaces a string field in an owned row, escaping when necessary.
func SetText(raw []byte, field, text string) ([]byte, error) {
	if simd.PlainJSON(text) {
		if out := PatchScalar(raw, field, text, `"`); out != nil {
			return out, nil
		}
	}
	return sjson.SetBytesOptions(raw, Path(field), text, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

// PatchScalar writes plain text or an encoded number into an owned compact
// object. A nil result leaves the input untouched for the general JSON path.
func PatchScalar(raw []byte, field, value, quote string) []byte {
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' || (len(raw) > 2 && raw[1] != '"') ||
		field == "" || !simd.PlainJSON(field) {
		return nil
	}
	if len(raw) == 2 {
		raw = raw[:1]
	} else if old := Lookup(raw, field); old.Exists() {
		start, end := old.Index, old.Index+len(old.Raw)
		if start <= 0 || end >= len(raw) {
			return nil
		}
		raw = Resize(raw, end, len(value)+2*len(quote)-len(old.Raw))
		start += copy(raw[start:], quote)
		start += copy(raw[start:], value)
		copy(raw[start:], quote)
		return raw
	} else {
		raw[len(raw)-1] = ','
	}
	out := slices.Grow(raw, len(field)+len(value)+6)
	out = append(out, '"')
	out = append(out, field...)
	out = append(out, `":`...)
	out = append(out, quote...)
	out = append(out, value...)
	out = append(out, quote...)
	return append(out, '}')
}
