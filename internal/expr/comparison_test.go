package expr

import (
	"strings"
	"testing"
	"time"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComparisons(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   any
	}{
		{"'A' COLLATE NOCASE IN ('a')", true},
		{"'a' COLLATE BINARY = ('A' COLLATE NOCASE)", false},
		{"'a' COLLATE NOCASE = ('A' COLLATE BINARY)", true},
		{"'a' COLLATE BINARY IS ('A' COLLATE NOCASE)", false},
		{"'a' COLLATE BINARY IN ('A' COLLATE NOCASE)", false},
		{"'a' IN ('A' COLLATE NOCASE)", true},
		{"('a' COLLATE BINARY,1) > ('A' COLLATE NOCASE,2)", true},
		{"'a' NOT IN ('b',NULL)", nil},
		{"'a' IN ('b','c','d','e','f','g','h','a')", true},
		{"NULL IN (X'aa',1,2,3,4,5,6,7)", nil},
		{"NULL IS NOT FALSE", true},
		{"2 IS TRUE", true}, {"0 IS FALSE", true}, {"0 IS NOT TRUE", true},
		{"NULL IS NULL", true},
		{"(1, NULL, 2) < (1, 2, 3)", nil},
		{"(1, 'A' COLLATE NOCASE, json_extract('[2]', '$[0]')) >= (1.0, 'a', 2)", true},
		{"(1, 3, NULL) > (1, 2, abs(-9223372036854775808))", true},
		{"NULL IS DISTINCT FROM NULL", false},
		{"(json_extract('[2]', '$[0]'), 1) < ('abc', 1)", true},
		{"false < json_extract('[true]', '$[0]')", true},
		{"json_extract('[true]', '$[0]') <= false", false},
		{"(json_extract('[true]', '$[0]'), 0) < (true, 1)", true},
		{"(json_extract('[false]', '$[0]'), 1) < (true, 0)", true},
		{"1 IS NOT DISTINCT FROM 1.0", true},
		{"9007199254740993 > 9007199254740992.0", true},
		{"9007199254740993 IN (9007199254740992.0)", false},
		{"(1,NULL) < (2,0)", true},
		{"(1,2) IN ((1,2),(1,abs(-9223372036854775808)))", true},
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

func TestTextInputs(t *testing.T) {
	var present bool
	bind := func(sql.Expr) (Input, error) {
		return Input{Kind: kindText, Text: func() (string, bool) { return "Ada", present }, Read: func() any {
			if !present {
				return nil
			}
			return "Ada"
		}}, nil
	}
	for _, query := range []string{"x COLLATE NOCASE IN ('ada','bob')", "x LIKE 'A%'", "(x,2) <= ('Ada',2)", "(x,2) < ('Z',0)", "(x,1) < (x,2)"} {
		t.Run(query, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(query), bind)
			require.NoError(t, err)
			assert.Nil(t, p.Numeric())
			run := p.Runner()
			present = true
			got, err := run(nil)
			require.NoError(t, err)
			assert.Equal(t, true, got)
			present = false
			got, err = run(nil)
			require.NoError(t, err)
			assert.Nil(t, got)
		})
	}
}

func TestBorrowedComparisons(t *testing.T) {
	var a, b bool
	boxed := func() any { t.Fatal("boxed text read"); return nil }
	bind := func(x sql.Expr) (Input, error) {
		if id, ok := x.(*sql.Ident); ok && id.Name == "a" {
			return Input{Kind: kindText, Read: boxed, Text: func() (string, bool) { return "Ada", a }}, nil
		}
		return Input{Kind: kindText, Read: boxed, Text: func() (string, bool) { return "ada", b }}, nil
	}
	for query, want := range map[string][4]any{
		"a = b":                          {nil, nil, nil, false},
		"a COLLATE NOCASE = b":           {nil, nil, nil, true},
		"'Ada' = a":                      {nil, true, nil, true},
		"a IS b":                         {true, false, false, false},
		"a IS NOT b COLLATE NOCASE":      {false, true, true, false},
		"(a COLLATE NOCASE, 2) > (b, 1)": {nil, nil, nil, true},
	} {
		t.Run(query, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(query), bind)
			require.NoError(t, err)
			run := p.Runner()
			for i, expected := range want {
				a, b = i&1 != 0, i&2 != 0
				got, err := run(nil)
				require.NoError(t, err)
				require.Equal(t, expected, got)
			}
			require.Zero(t, testing.AllocsPerRun(100, func() { _, err = run(nil) }))
			require.NoError(t, err)
		})
	}
}

func TestOrder(t *testing.T) {
	for _, tc := range []struct {
		a, b       any
		want       int
		comparable bool
	}{
		{[]byte{1}, []byte{2}, -1, true},
		{int64(1), int64(1), 0, true},
		{true, false, 1, true},
		{nil, nil, 0, false},
		{int64(1), "1", 0, false},
		{int64(1), 1.0, 0, true},
		{int64(9007199254740993), 9007199254740992.0, 1, true},
		{9007199254740992.0, int64(9007199254740993), -1, true},
		{time.Unix(1, 0), time.Unix(1, 0).UTC(), 0, true},
	} {
		got, ok := valueOrder(tc.a, tc.b, false)
		assert.Equal(t, tc.comparable, ok)
		if ok {
			assert.Equal(t, tc.want, got)
		}
	}
}

func TestInDates(t *testing.T) {
	instant := time.Date(2026, 2, 3, 4, 5, 6, 123, time.UTC)
	local := instant.In(time.FixedZone("sales", 7200))
	for _, tc := range []struct {
		left, right time.Time
		match       bool
	}{
		{instant, local, true}, {local, instant, true}, {instant, local.Add(1), false},
	} {
		p, err := Compile(sql.MustParseExprString("created IN (?)"), func(x sql.Expr) (Input, error) {
			if _, ok := x.(*sql.BindExpr); ok {
				return Constant(tc.right)
			}
			return Input{Kind: kindDate, Read: func() any { return tc.left }}, nil
		})
		require.NoError(t, err)
		got, err := p.Runner()(nil)
		require.NoError(t, err)
		assert.Equal(t, tc.match, got)
	}
}

func FuzzNoCase(f *testing.F) {
	for _, pair := range [][2]string{
		{"", "a"}, {"π", "πx"}, {"SQL", "sql"}, {"APPLE", "aPpleS"}, {"σσ", "Σς"},
		{"K", "k"}, {"İstanbul", "istanbul"}, {"\xff", "\xfe"}, {"\xc0B", "�a"}, {"雪", "雪"},
	} {
		f.Add(pair[0], pair[1])
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		want := strings.Compare(strings.ToLower(a), strings.ToLower(b))
		assert.Equal(t, want, CompareNoCase(a, b))
		assert.Equal(t, -want, CompareNoCase(b, a))
	})
}

func TestListType(t *testing.T) {
	_, err := Compile(sql.MustParseExprString("n IN (1, ?)"), func(x sql.Expr) (Input, error) {
		if _, ok := x.(*sql.BindExpr); ok {
			return Input{Kind: kindInteger, Value: "2"}, nil
		}
		return Input{Kind: kindInteger, Integer: func() (int64, bool) { return 2, true }}, nil
	})
	require.ErrorContains(t, err, "invalid integer IN element string")
}
