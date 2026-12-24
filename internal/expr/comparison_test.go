package expr

import (
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/require"
)

func TestComparisons(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   any
	}{
		{"'A' COLLATE NOCASE IN ('a')", true},
		{"'a' NOT IN ('b',NULL)", nil},
		{"'a' IN ('b','c','d','e','f','g','h','a')", true},
		{"NULL IS NOT FALSE", true},
		{"2 IS TRUE", true}, {"0 IS FALSE", true}, {"0 IS NOT TRUE", true},
		{"NULL IS NULL", true},
		{"NULL IS DISTINCT FROM NULL", false},
		{"1 IS NOT DISTINCT FROM 1.0", true},
		{"9007199254740993 > 9007199254740992.0", true},
		{"9007199254740993 IN (9007199254740992.0)", false},
		{"(1,NULL) < (2,0)", true},
		{"(1,NULL) < (1,0)", nil},
		{"(NULL,0) = (NULL,1)", false},
		{"(1,2) < (2,9223372036854775807+1)", true},
		{"2 IN (3,1+1)", true},
		{"json_extract('{\"n\":2}','$.n') * 3", int64(6)},
		{"json_extract('{\"n\":2.5}','$.n') + 1", 3.5},
		{"'abc' MATCH 'b'", true},
		{"'abc' REGEXP '^.b'", true},
		{"'abc' NOT GLOB 'a[^b]c'", true},
	} {
		t.Run(tc.source, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(tc.source), nil)
			require.NoError(t, err)
			got, err := p.Runner()(nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
