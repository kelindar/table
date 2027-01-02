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

// valueEnd validates one scalar and marks strings that need no unescaping.
func valueEnd(data []byte, raw string, start int) (int, bool) {
	end := len(raw) - 1
	switch raw[start] {
	case '"':
		end = stringEnd(raw, start+1)
		if end < 0 || end >= len(raw) {
			return 0, false
		}
		if simd.PlainJSON(raw[start+1 : end-1]) {
			return end, true
		}
	case 't', 'f', 'n', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if i := strings.IndexByte(raw[start:end], ','); i >= 0 {
			end = start + i
		}
	default:
		return 0, false
	}
	if !jsontext.Value(data[start:end]).IsValid() {
		return 0, false
	}
	return end, false
}

// stringEnd returns the byte after the first unescaped closing quote.
// The caller validates the enclosed bytes separately.
func stringEnd(raw string, pos int) int {
	for {
		i := strings.IndexByte(raw[pos:], '"')
		if i < 0 {
			return -1
		}
		quote := pos + i
		j := quote
		for j > pos && raw[j-1] == '\\' {
			j--
		}
		if (quote-j)%2 == 0 {
			return quote + 1
		}
		pos = quote + 1
	}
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

// Zero entries fall back to GJSON for Unicode escapes.
var escapes = [256]byte{'n': '\n', 'r': '\r', 't': '\t', 'b': '\b', 'f': '\f', '"': '"', '/': '/', '\\': '\\'}

// readString scans a quoted value in a validated row. Unescaped text borrows
// the row. Unicode escapes use GJSON's surrogate-pair handling.
func readString(tail string) (string, int) {
	var out strings.Builder
	quote := 0
	for pos := 1; pos < len(tail); {
		if quote < pos {
			i := strings.IndexByte(tail[pos:], '"')
			if i < 0 {
				break
			}
			quote = pos + i
		}
		i := strings.IndexByte(tail[pos:quote], '\\')
		if i < 0 {
			s := tail[pos:quote]
			if pos != 1 {
				out.WriteString(s)
				s = out.String()
			}
			return s, quote + 1
		}
		i += pos
		ch := escapes[tail[i+1]]
		if ch == 0 {
			return "", 0
		}
		if pos == 1 {
			out.Grow(quote - 1)
		}
		out.WriteString(tail[pos:i])
		out.WriteByte(ch)
		pos = i + 2
	}
	return "", 0
}

// LookupText borrows the string in a validated row. Fall back for escaped
// keys, Unicode escapes and noncompact objects.
func LookupText(data []byte, field string) (string, bool) {
	raw := Borrow(data)
	if off := simd.FieldOffset(raw, field); off != 0 && raw[off] == '"' {
		if s, n := readString(raw[off:]); n != 0 {
			return s, true
		}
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
	// Every 19-digit magnitude fits uint64. Keep the original digits for exact reads.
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
		if s, n := readString(tail); n != 0 {
			return gjson.Result{Type: gjson.String, Str: s, Raw: tail[:n], Index: off}
		}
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
