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
func readString(tail string, off int) (gjson.Result, bool) {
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
			return gjson.Result{Type: gjson.String, Str: s, Raw: tail[:quote+1], Index: off}, true
		}
		i += pos
		ch := escapes[tail[i+1]]
		if ch == 0 {
			return gjson.Result{}, false
		}
		if pos == 1 {
			out.Grow(quote - 1)
		}
		out.WriteString(tail[pos:i])
		out.WriteByte(ch)
		pos = i + 2
	}
	return gjson.Result{}, false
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
	n, size := integerToken(raw[off:])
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
	for range fields {
		i, tail := matchInteger(raw, fields)
		if i < 0 || seen&(1<<i) != 0 {
			return false
		}
		seen |= 1 << i
		n, size := integerToken(tail)
		if size == 0 {
			return false
		}
		out[i] = n
		raw = tail[size:]
	}
	return true
}

// Reject different initials before comparing entire quoted names.
func matchInteger(raw string, fields []string) (int, string) {
	if len(raw) >= 6 && (raw[0] == '{' || raw[0] == ',') {
		for i, f := range fields {
			if len(f) > 1 && raw[2] == f[1] && strings.HasPrefix(raw[1:], f) {
				return i, raw[1+len(f):]
			}
		}
	}
	return -1, ""
}

func integerToken(tail string) (int64, int) {
	if len(tail) > 1 && tail[0]-'0' <= 9 && (tail[1] == ',' || tail[1] == '}') {
		return int64(tail[0] - '0'), 1
	}
	n, i := decimal(tail)
	if i < len(tail) && tail[i] != ',' && tail[i] != '}' && tail[i] > ' ' {
		return 0, 0
	}
	return n, i
}

// ParseInteger requires the entire token to be a signed decimal.
func ParseInteger(raw string) (int64, bool) {
	n, i := decimal(raw)
	if i == 0 || i != len(raw) {
		return 0, false
	}
	return n, true
}

// Every 19-digit magnitude fits in uint64, including abs(MinInt64).
// Check the signed bound just once after accumulating the digits.
func decimal(s string) (int64, int) {
	negative := strings.HasPrefix(s, "-")
	start := 0
	if negative {
		start = 1
	}
	var n uint64
	i := start
	for ; i < len(s) && i-start < 19; i++ {
		d := s[i] - '0'
		if d > 9 {
			break
		}
		n = n*10 + uint64(d)
	}
	switch {
	case i == start || i > start+1 && s[start] == '0':
		return 0, 0
	case negative && n <= 1<<63:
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
	if off == 0 {
		return gjson.Get(raw, Path(field))
	}
	tail := raw[off:]
	// Parse consumes the entire suffix for containers, so use a bounded lookup.
	if tail[0] <= ' ' || tail[0] == '{' || tail[0] == '[' {
		return gjson.Get(raw, Path(field))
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
	if out := patchText(raw, field, text); out != nil {
		return out, nil
	}
	return sjson.SetBytesOptions(raw, Path(field), text, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
}

// patchText writes directly into an owned compact object. A nil result
// leaves raw untouched for SJSON to handle escaping or other layouts.
func patchText(raw []byte, field, text string) []byte {
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' || (len(raw) > 2 && raw[1] != '"') ||
		field == "" || !simd.PlainJSON(field) || !simd.PlainJSON(text) {
		return nil
	}
	if len(raw) == 2 {
		raw = raw[:1]
	} else {
		old := Lookup(raw, field)
		if old.Exists() {
			return overwriteText(raw, old, text)
		}
		raw[len(raw)-1] = ','
	}
	out := slices.Grow(raw, len(field)+len(text)+6)
	out = append(out, '"')
	out = append(out, field...)
	out = append(out, `":"`...)
	out = append(out, text...)
	return append(out, `"}`...)
}

func overwriteText(raw []byte, old gjson.Result, text string) []byte {
	start, end := old.Index, old.Index+len(old.Raw)
	if start <= 0 || end >= len(raw) {
		return nil
	}
	raw = Resize(raw, end, len(text)+2-len(old.Raw))
	raw[start] = '"'
	copy(raw[start+1:], text)
	raw[start+1+len(text)] = '"'
	return raw
}
