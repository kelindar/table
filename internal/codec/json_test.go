package codec

import (
	"encoding/json/jsontext"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func TestLookupJSON(t *testing.T) {
	long := strings.Repeat("ab,界", 100)
	for _, doc := range []string{
		`{"a":"` + long + `","x":42,"b":false}`,
		`{"a":999999999999999,"x":9007199254740993,"b":0}`,
		`{"a":1.25,"x":5e-12,"b":-0}`,
		`{"a":"` + long + `\"tail","x":-0,"b":true}`,
		`{"a":[{"x":1}],"x":{"x":3},"b":null}`,
		`{"a": {"x":9},"x": [true,false],"b":2}`,
		`{"\u0078":1,"x":2,"a":"\u0061"}`,
		`{"a":"\"x\":2","x":-1.23e+12}`,
		`{"x":9223372036854775807,"a":-9223372036854775808}`,
		`{"a":-9007199254740993,"x":-9999999999999999999,"b":-10000000000000000000}`,
		`{"a":-0.125,"x":-1e9,"b":-0}`,
		`{"a":9223372036854775808,"x":9999999999999999999,"b":10000000000000000000}`,
		`{"a":1766677777777777777,"x":1766677777777777778,"b":18446744073709551615}`,
		`{"x.y":3,"*":4,":key":5,"x":6}`,
		`{ "x" : "a", "a" : 1 }`,
	} {
		for _, key := range []string{"a", "x", "b", "x.y", "*", ":key", "missing"} {
			want := gjson.Get(doc, Path(key))
			text, ok := LookupText([]byte(doc), key)
			assert.Equal(t, want.Type == gjson.String, ok, key)
			assert.Equal(t, want.Str, text, key)
			got := Lookup([]byte(doc), key)
			assert.Equal(t, want, got, key)
			assert.Equal(t, math.Signbit(want.Num), math.Signbit(got.Num))
		}
	}
}

func BenchmarkLookupJSON(b *testing.B) {
	for _, n := range []int{16, 256, 4096} {
		doc := []byte(`{"name":"` + strings.Repeat("a", n) + `","score":12.5}`)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.SetBytes(int64(len(doc)))
			for b.Loop() {
				Lookup(doc, "score")
			}
		})
	}
}

func TestEscapedString(t *testing.T) {
	for _, escape := range []string{`\n\t\r\f\b\/`, `\\`, `\"`, `\\\"`, `\uD83D\uDE00`, `\n\u0061`, strings.Repeat(`\n`, 64)} {
		for n := 0; n < 68; n++ {
			doc := `{"s":"` + strings.Repeat("x", n) + escape + strings.Repeat("火", 32) + `","next":"value"}`
			assert.Equal(t, gjson.Get(doc, "s"), Lookup([]byte(doc), "s"))
		}
	}
}

func FuzzCompact(f *testing.F) {
	f.Add([]byte(`{"a":999999999999999,"b":9007199254740993,"c":-0}`))
	f.Add([]byte(`{"s":"abc","n":123,"b":true}`))
	f.Add([]byte(`{"n":2.5,"s":"end"}`))
	f.Add([]byte(`{"s":"a\n\"火\\","n":-2.55e3}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		var fields [8]compactField
		if scanCompact(data, fields[:]) == 0 {
			return
		}
		require.True(t, jsontext.Value(data).IsValid())
		doc := string(data)
		VisitCompact(data, func(name string, v gjson.Result) bool {
			want := gjson.Get(doc, Path(name))
			assert.Equal(t, want.Raw, v.Raw)
			assert.Equal(t, want.Str, v.Str)
			assert.Equal(t, math.Float64bits(want.Num), math.Float64bits(v.Num))
			return true
		})
	})
}

const patchField = "name"

func TestPatchText(t *testing.T) {
	for _, doc := range []string{"{}", "{ }", `{"x":1}`, `{"x":1,"name":null}`, `{"name":"old","x":1}`, `{"n\u0061me":"old","x":1}`, `{"name":{"x":1},"z":"tail"}`, `{"name":"` + strings.Repeat("x", 1024) + `","x":1}`} {
		for _, field := range []string{patchField, "x.y", "*", "0", ":key", "@id", `x"y`, "界"} {
			for _, text := range []string{"", "a<&>\x7f", strings.Repeat("a", 255), strings.Repeat("b", 256), strings.Repeat("c", 512), "\n\t\"\\界", "\xff"} {
				want, err := sjson.SetBytesOptions([]byte(doc), Path(field), text, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
				require.NoError(t, err)
				got, err := SetText([]byte(doc), field, text)
				require.NoError(t, err)
				assert.Equal(t, string(want), string(got), field)
			}
		}
	}
}

func BenchmarkPatchText(b *testing.B) {
	for _, n := range []int{16, 256, 4096} {
		v := strings.Repeat("a", n)
		for _, doc := range []string{"{}", `{"x":1}`} {
			b.Run(doc+"/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := SetText([]byte(doc), patchField, v); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestVisitCompact(t *testing.T) {
	for _, raw := range []string{
		`{}`, `{"abcde}`, `{"a":1,}`, `{"a":1,"a":2}`, `{"a" :1}`, `{"a":01}`,
		`{"a":"x}`, `{"a":"x"!}`, `{"a":[]}`, `{"a":1, "b":2}`,
		`{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9}`,
	} {
		assert.False(t, VisitCompact([]byte(raw), func(string, gjson.Result) bool {
			t.Errorf("visited a field before validating %s", raw)
			return false
		}), raw)
	}
	data := []byte(`{"a":"first","b":1}`)
	var seen []string
	require.True(t, VisitCompact(data, func(key string, v gjson.Result) bool {
		seen = append(seen, key, v.Str)
		return false
	}))
	clear(data)
	assert.Equal(t, []string{"a", "first"}, seen)
}

func TestLookupInteger(t *testing.T) {
	for _, n := range []int64{math.MinInt64, math.MinInt64 + 1, -1700000000000000001, -1, 0, 1, 1<<53 + 1, 1700000000000000001, math.MaxInt64} {
		raw := strconv.FormatInt(n, 10)
		t.Run(raw, func(t *testing.T) {
			value, valid := ParseInteger(raw)
			require.True(t, valid)
			require.Equal(t, n, value)
			for _, suffix := range []string{",", "}", " ", "0e0"} {
				_, valid = ParseInteger(raw + suffix)
				require.False(t, valid, suffix)
			}
			for _, doc := range []string{`{"x":` + raw + `,"y":1}`, `{"y":"z","x":` + raw + `}`, `{"x": ` + raw + ` }`} {
				got, ok := LookupInteger([]byte(doc), "x")
				require.True(t, ok, doc)
				assert.Equal(t, n, got)
			}
		})
	}
	for _, raw := range []string{"", "-", "01", "1e2", "1.5", "null", "true", `"1"`, "9223372036854775808", "-9223372036854775809", "18446744073709551616", "-10000000000000000000"} {
		_, ok := LookupInteger([]byte(`{"x":`+raw+`}`), "x")
		_, parsed := ParseInteger(raw)
		assert.False(t, parsed, raw)
		assert.False(t, ok, raw)
	}
}

func TestIntegerRow(t *testing.T) {
	fields := []string{`"arm":`, `"a":`, `"n":`}
	var got [3]int64
	require.False(t, IntegerRow(`{"x":7}`).Decode(append(fields, `"x":`), &got))
	for _, n := range []int64{math.MinInt64, -1, 0, 9, 10, 1<<53 + 1, math.MaxInt64} {
		row := IntegerRow(`{"n":` + strconv.FormatInt(n, 10) + `,"arm":2,"a":7}`)
		require.True(t, row.Decode(fields, &got))
		require.Equal(t, [3]int64{2, 7, n}, got)
	}
	// Prefixes must not alias, regardless of the physical field order.
	for _, row := range []IntegerRow{
		`{"a":7,"arm":2,"n":-10}`, `{"a":7,"n":-10,"arm":2}`,
		`{"arm":2,"a":7,"n":-10}`, `{"arm":2,"n":-10,"a":7}`,
		`{"n":-10,"a":7,"arm":2}`, `{"n":-10,"arm":2,"a":7}`,
	} {
		require.True(t, row.Decode(fields, &got), row)
		require.Equal(t, [3]int64{2, 7, -10}, got)
	}
	for _, raw := range []string{"1.5", "1e2", "null", "9223372036854775808", "-9223372036854775809", "01", "", " 9"} {
		row := IntegerRow(`{"arm":1,"a":2,"n":` + raw + "}")
		assert.False(t, row.Decode(fields, &got), raw)
	}
	for _, row := range []IntegerRow{"", `{ "a":1}`, `{"other":1}`, `{"a":1,"a":2,"n":3}`, `{"arm":1,"a":2}`, `{"a":1,"arm":3,"another":4}`} {
		assert.False(t, row.Decode(fields, &got), row)
	}
}

func TestObjectLen(t *testing.T) {
	for doc, n := range map[string]int{
		`{}`: 0, `{"a":"ok","b":2}`: 2, `{"a":[1, 2],"s":"a\"b"}`: 2,
		`{"a":0,"a":1}`: -1, `{"a":1,"\u0061":2}`: -1, `{"x":1,}`: -1,
		`{"x":01}`: -1, `{"x":"\uD800"}`: -1, `null`: -1, `[]`: -1,
	} {
		assert.Equal(t, n, ObjectLen([]byte(doc)), doc)
	}
}
