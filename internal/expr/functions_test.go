package expr

import (
	"math"
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtraFunctions(t *testing.T) {
	for _, tc := range []struct {
		q    string
		want any
	}{
		{"42 IN ()", false}, {"NULL NOT IN ()", true}, {"(1,2) IN ((1,2),(3,4))", true}, {"(1,2) NOT IN ((1,NULL),(2,3))", nil},
		{"'x' LIKE (NULL || 'x')", nil}, {"NULL LIKE 'x'", nil}, {"'x' GLOB NULL", nil}, {"NULL || 'x'", nil}, {"~5", int64(-6)}, {"2<<3", int64(16)}, {"5 >> -2", int64(20)},
		{"json_extract('{\"k\":\"A\"}', '$.k') COLLATE NOCASE IN ('a')", true},
		{"instr('界ab','b')", int64(3)}, {"reverse('aa界')", "界aa"}, {"right('hello界',2)", "o界"}, {"left('hello',-1)", "hell"},
		{"concat('a',NULL,'b',3)", "ab3"}, {"concat_ws(',',NULL,'a','b')", "a,b"}, {"repeat('hi',2)", "hihi"},
		{"split_part('a:b:c',':',-1)", "c"}, {"lpad('x',4,'界a')", "界a界x"}, {"rpad('x',3,'界')", "x界界"},
		{"sign(-2)", int64(-1)}, {"trunc(1.8)", 1.0}, {"mod(5,2)", 1.0}, {"greatest(2,3.5,1)", 3.5}, {"least('a','b')", "a"},
		{"log(100)", 2.0}, {"log(2,8)", 3.0}, {"log(1,3)", nil}, {"mod(5,0)", nil}, {"sqrt(-1)", nil},
		{"round(123,-1)", 120.0}, {"round(10,9223372036854775807)", 10.0}, {"round(1,NULL)", nil},
		{"cos(0)", 1.0}, {"sin(0)", 0.0}, {"degrees(pi())", 180.0}, {"iif(true,42,9223372036854775807+1)", int64(42)}, {"if(false,2,3)", int64(3)},
		{"hex(unhex('ff00'))", "FF00"}, {"base64(unbase64('aGk='))", "aGk="}, {"octet_length('界')", int64(3)},
		{"date_part('month','2024-02-29')", int64(2)}, {"date_diff('day','2024-02-28','2024-03-01')", int64(2)},
		{"date(date_add('day','2024-02-28',1))", "2024-02-29"}, {"date(date_trunc('month','2024-02-29'))", "2024-02-01"},
		{"timediff('2024-01-02','2024-01-01')", "+0000-00-01 00:00:00.000"},
		{"json_contains('[1,2]','2')", true}, {"json_contains('{\"a\":2,\"b\":3}','{\"a\":2}')", true},
		{"json_exists('{\"a\":null}','$.a')", true}, {"json_exists('{}','$.a')", false}, {"json_keys('{\"a\":2}')", []byte(`["a"]`)},
		{"json_insert('{\"a\":1}','$.a',2,'$.b',3)", []byte(`{"a":1,"b":3}`)},
		{"json_replace('{\"a\":1}','$.a',2,'$.b',3)", []byte(`{"a":2}`)},
	} {
		t.Run(tc.q, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(tc.q), nil)
			require.NoError(t, err)
			got, err := p.Runner()(nil)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSignNaN(t *testing.T) {
	got, err := signCall([]any{math.NaN()})
	require.NoError(t, err)
	assert.Equal(t, int64(0), got)
}

func TestNumericCall(t *testing.T) {
	x, ok := -3.25, true
	p, err := Compile(sql.MustParseExprString("round(sqrt(pow(x, 2)), 1)"), func(sql.Expr) (Input, error) {
		return Input{Kind: kindNumber, Real: func() (float64, bool) { return x, ok }}, nil
	})
	require.NoError(t, err)
	eval := p.Numeric()
	require.NotNil(t, eval)
	_, got, valid, err := eval()
	require.NoError(t, err)
	assert.True(t, valid)
	assert.Equal(t, 3.3, got)
	assert.Zero(t, testing.AllocsPerRun(100, func() { _, _, _, err = eval() }))
	require.NoError(t, err)
	ok = false
	_, _, valid, err = eval()
	require.NoError(t, err)
	assert.False(t, valid)
}

func TestNullArgumentError(t *testing.T) {
	p, err := Compile(sql.MustParseExprString("pow(NULL, abs(-9223372036854775808))"), nil)
	require.NoError(t, err)
	_, err = p.Runner()(nil)
	require.ErrorContains(t, err, "integer overflow in abs")
}
