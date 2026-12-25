package table

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"math"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestCompactImport(t *testing.T) {
	defs := mustFields(Schema{"s": "TEXT", "n": "INTEGER", "b": "BOOLEAN", "v": "REAL", "j": "JSON"})
	for _, doc := range []string{
		`{"s":"hi","n":9223372036854775807,"b":false,"v":-1.5e2,"j":null}`,
		`{"s":"","b":true,"n":-1}`, `{"v":3.14,"s":"tail"}`,
		`{"s":"\"雪\\","n":-42,"b":true}`, `{"s":"abc\n\t\uD83D\uDE00","j":null}`,
	} {
		buf := []byte(doc)
		var fields [8]compactField
		require.Positive(t, scanCompact(buf, fields[:]))
		row := Row{schema: defs}
		require.NoError(t, row.UnmarshalJSON(buf))
		clear(buf)
		data, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, doc, string(data))
	}
	for _, doc := range []string{
		`{"s":"a","s":"b"}`, `{"s":"a","\u0073":"b"}`, `{"s":"a",}`,
		`{"s":"\uD800"}`, `{"s":"\q"}`, `{"s":"x\","n":0}`, "{\"s\":\"\xff\"}",
		`{"s":"a","v":01}`, `{"v":1e}`, `{"s":"x","b":trueX}`,
		`{"s":"x","n":3.14}`, `{"s":"x","n":9223372036854775808}`,
	} {
		row := Row{schema: defs}
		require.NoError(t, row.Set("s", "original"))
		require.ErrorIs(t, row.UnmarshalJSON([]byte(doc)), ErrInvalidValue, doc)
		got, ok := row.Get[string]("s")
		require.True(t, ok)
		assert.Equal(t, "original", got)
	}
}

func TestEscapedString(t *testing.T) {
	for _, escape := range []string{`\n\t\r\f\b\/`, `\\`, `\"`, `\\\"`, `\uD83D\uDE00`, `\n\u0061`, strings.Repeat(`\n`, 64)} {
		for n := 0; n < 68; n++ {
			doc := `{"s":"` + strings.Repeat("x", n) + escape + strings.Repeat("火", 32) + `","next":"value"}`
			assert.Equal(t, gjson.Get(doc, "s"), lookupJSON([]byte(doc), "s"))
		}
	}
}

func TestBlobJSON(t *testing.T) {
	defs := mustFields(Schema{"b": "BLOB"})
	data := []byte(strings.Repeat("\x00\xfe\xff", 123) + "a")
	row := Row{schema: defs}
	require.NoError(t, row.Set("b", data))
	want := `"` + base64.StdEncoding.EncodeToString(data) + `"`
	v, ok := row.Get[jsontext.Value]("b")
	require.True(t, ok)
	assert.Equal(t, want, string(v))
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.Equal(t, `{"b":`+want+`}`, string(raw))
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
		visitCompact(data, func(name string, v gjson.Result) bool {
			want := gjson.Get(doc, jsonPath(name))
			assert.Equal(t, want.Raw, v.Raw)
			assert.Equal(t, want.Str, v.Str)
			assert.Equal(t, math.Float64bits(want.Num), math.Float64bits(v.Num))
			return true
		})
	})
}

func BenchmarkImport(b *testing.B) {
	defs := mustFields(Schema{"name": "TEXT", "score": "REAL", "tag": "TEXT"})
	s := strings.Repeat("a", 4096)
	for _, tc := range []struct{ name, doc string }{
		{"single", `{"name":"` + s + `"}`},
		{"mixed", `{"name":"` + s + `","score":3.14,"tag":"red"}`},
		{"trailing", `{"name":"` + s + `","score":3.14}`},
		{"escaped", `{"name":"` + s + `\n"}`},
	} {
		data := []byte(tc.doc)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r := Row{schema: defs}
				if err := r.UnmarshalJSON(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkReadEscaped(b *testing.B) {
	row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(`{"name":"a\n` + strings.Repeat("a", 4096) + `"}`))}
	var reader RowReader
	for b.Loop() {
		reader.Reset(row)
		if _, ok := reader.Get[string]("name"); !ok {
			b.Fatal("missing name")
		}
	}
}
