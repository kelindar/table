package expr

import (
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScalarCalls(t *testing.T) {
	for source, want := range map[string]any{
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
