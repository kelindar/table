package sql

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeek(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE positions(n INTEGER, label TEXT)")
	mustRun(t, e, "INSERT INTO positions(n,label) VALUES (-9223372036854775808,'a'),(-1,'B'),(1700000000000000000,'b'),(1700000000000000001,'b'),(9223372036854775807,'c')")
	mustRun(t, e, "INSERT INTO positions(label) VALUES ('z')")
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"n>=-9223372036854775808 AND n<0 ORDER BY n", []any{int64(math.MinInt64), int64(-1)}},
		{"(n>1700000000000000000 AND n<=9223372036854775807) ORDER BY n DESC", []any{int64(math.MaxInt64), int64(1700000000000000001)}},
		{"n>=10 AND n<0 ORDER BY n", []any{}},
		{"label>='a' AND label<'c' ORDER BY label DESC LIMIT 1 OFFSET 2", []any{int64(math.MinInt64)}},
		{"(n,_id)>=(1700000000000000001,'') ORDER BY n,_id", []any{int64(1700000000000000001), int64(math.MaxInt64)}},
		{"(n,_id)<=(1700000000000000000,'') ORDER BY n DESC,_id DESC", []any{int64(-1), int64(math.MinInt64)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			query := "SELECT n FROM positions WHERE " + tc.query
			first := mustRun(t, e, query)
			assert.Equal(t, tc.want, pageValues(t, first))
			r := mustRun(t, e, query)
			require.NotNil(t, r.Next)
			assert.Equal(t, tc.want, pageValues(t, r))
		})
	}
}

func TestSeekFallback(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE positions(n INTEGER,label TEXT)")
	mustRun(t, e, "INSERT INTO positions(n,label) VALUES (1,'a')")
	for _, q := range []string{
		"n>0.5 ORDER BY n", "n>0 AND n>0 ORDER BY n", "n>0 ORDER BY n,label", "n>0 ORDER BY n,label,_id DESC", "n>0 ORDER BY n,_id COLLATE NOCASE",
		"label>='a' ORDER BY label COLLATE NOCASE", "n>0 ORDER BY n+1", "(n,label)>(0,'a') ORDER BY n", "(n,_id)>(0,'') ORDER BY n DESC", "n=1 ORDER BY n", "n>0 ORDER BY _id",
	} {
		r := mustRun(t, e, "SELECT n FROM positions WHERE "+q)
		assert.Nil(t, r.Next, q)
		assert.Equal(t, []any{int64(1)}, r.Values, q)
	}
}
