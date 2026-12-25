package table

import (
	"encoding/json/jsontext"
	"strings"
	"unsafe"

	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
)

// borrowJSON is a read-only view for scanning. Copy any strings that
// outlive the input, including keys and values returned by gjson.
func borrowJSON(data []byte) string {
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
	raw := borrowJSON(data)
	n := 0
	for pos := 1; pos < len(data)-1; {
		if n == len(fields) || data[pos] != '"' {
			return 0
		}
		key := pos + 1
		k := strings.IndexByte(raw[key:], '"')
		if k <= 0 {
			return 0
		}
		k += key
		if k+2 >= len(data)-1 || data[k+1] != ':' || !simd.PlainJSON(raw[key:k]) {
			return 0
		}
		for _, prev := range fields[:n] {
			if raw[key:k] == raw[prev.key:prev.start-2] {
				return 0
			}
		}
		start := k + 2
		end := len(raw) - 1
		plain := false
		switch raw[start] {
		case '"':
			end = stringEnd(raw, start+1)
			if end < 0 || end >= len(raw) {
				return 0
			}
			plain = simd.PlainJSON(raw[start+1 : end-1])
		case 't', 'f', 'n', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			if i := strings.IndexByte(raw[start:end], ','); i >= 0 {
				end = start + i
			}
		default:
			return 0
		}
		// Validate just this token, including UTF-8 and Unicode escape pairs.
		if !plain && !jsontext.Value(data[start:end]).IsValid() {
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

// visitCompact copies the validated document once. Staged field names and
// strings can share that immutable copy after UnmarshalJSON returns.
func visitCompact(data []byte, visit func(string, gjson.Result) bool) bool {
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
		ch := tail[i+1]
		switch ch {
		case 'n':
			ch = '\n'
		case 'r':
			ch = '\r'
		case 't':
			ch = '\t'
		case 'b':
			ch = '\b'
		case 'f':
			ch = '\f'
		case '"', '/', '\\':
		default:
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
