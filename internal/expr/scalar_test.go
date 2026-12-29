package expr

import (
	"math"
	"strings"
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScalarCalls(t *testing.T) {
	for source, want := range map[string]any{
		`json_extract('{"0":7}','$.0')`: int64(7),
		`json_type('1.1')`:              "real",
		`json_type('true')`:             "true",
		`json_type('"hi"')`:             kindText,
		`cast(json_extract('9007199254740993','$') as integer)`:    int64(9007199254740993),
		`cast(json_extract('9223372036854775807','$') as integer)`: int64(math.MaxInt64),
		`cast(json_extract('-9223372036854775808','$') as real)`:   float64(math.MinInt64),
		`cast(json_extract('1.25','$') as real)`:                   1.25,
		`cast(json_extract('-1.25','$') as integer)`:               int64(-1),
		`cast(true as integer)`:                                    int64(1),
		`cast(false as integer)`:                                   int64(0),
		`cast(NULL as text)`:                                       nil,

		"round(12.345,2)": 12.35, "abs(-4)": int64(4), "abs(-1.25)": 1.25, "abs(NULL)": nil,
		"trim(' a ')": "a", "ltrim('xxxabc','x')": "abc", "substr('éabc',2,2)": "ab", "substr('abc',-1)": "c",
		"replace('abc','b','!')": "a!c", "cast('9223372036854775807' as integer)": int64(9223372036854775807),
		"cast(1.25 as text)": "1.25", "json_valid('no')": false,
		`json_extract('{"a":[null,true,"word"]}','$.a[2]')`: "word",
		`json_extract('{"n":9007199254740993}','$.n')`:      int64(9007199254740993),
		`json_type('{"n":null}','$.n')`:                     "null", `json_array_length('[1,2,3]')`: int64(3),
		`'{"a":{"b":2}}' -> 'a' ->> 'b'`:          int64(2),
		`json_extract('{"a":"abc"}','$.a')='abc'`: true,
	} {
		t.Run(source, func(t *testing.T) {
			tree, err := sql.ParseExprString(source)
			require.NoError(t, err)
			p, err := Compile(tree, nil)
			require.NoError(t, err)
			got, err := p.Runner()(nil)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func TestSubstring(t *testing.T) {
	const asciiPrefix = "abc界"
	for _, tc := range []struct {
		input         string
		start, length int64
		want          string
	}{
		{"abcdef", 2, 3, "bcd"}, {"abcdef", -3, 2, "de"}, {"abcdef", 4, -2, "bc"},
		{"abcdef", 0, 2, "a"}, {asciiPrefix, 1, 3, "abc"}, {asciiPrefix, 3, 2, "c界"},
		{"éa🔥b", -2, 2, "🔥b"}, {"a\xffb", 2, 1, "�"}, {"abc", 1, math.MaxInt64, "abc"},
		{"aé界🔥", 4, -2, "é界"}, {"aé界🔥", -6, 3, "a"},
		{"ab界🔥", 6, -3, "界🔥"}, {"é界", 2, math.MaxInt64, "界"},
		{"abc\xff\xffd", 3, 3, "c��"}, {asciiPrefix, 9, 2, ""},
		{"abcdef", math.MaxInt64, 5, ""}, {"a", math.MinInt64, 1, ""},
	} {
		for _, name := range []string{"substring", "substr"} {
			got, err := textCall(name, []any{tc.input, tc.start, tc.length})
			require.NoError(t, err)
			assert.Equal(t, tc.want, got, tc)
		}
	}
}

func BenchmarkSubstring(b *testing.B) {
	p, err := Compile(sql.MustParseExprString("substr(x,2048,16)"), func(sql.Expr) (Input, error) { return Input{Kind: "text", Env: true}, nil })
	require.NoError(b, err)
	run := p.Runner()
	var input any = strings.Repeat("abcd", 1024)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := run(input); err != nil {
			b.Fatal(err)
		}
	}
}
