package expr

import (
	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"testing"
)

func TestDocuments(t *testing.T) {
	for q, want := range map[string]string{
		`json_object('a',json_array(1,NULL,'x'))`:        `{"a":[1,null,"x"]}`,
		`json_set('{"a":[1]}','$.a[#]',2,'$.b',NULL)`:    `{"a":[1,2],"b":null}`,
		`json_patch('{"a":1,"b":2}','{"a":null,"c":3}')`: `{"b":2,"c":3}`,
		`json_remove('{"a":[1,2]}','$.a[0]')`:            `{"a":[2]}`,
		`json_set('[]','$[999999999]',2)`:                `[]`,
	} {
		x, err := sql.ParseExprString(q)
		require.NoError(t, err)
		p, err := Compile(x, nil)
		require.NoError(t, err)
		v, err := p.Runner()(nil)
		require.NoError(t, err)
		require.JSONEq(t, want, string(v.([]byte)), q)
	}
}

func TestStoredJSON(t *testing.T) {
	var present bool
	doc := gjson.Parse(`{"n":42}`)
	p, err := Compile(sql.MustParseExprString("json_extract(doc,'$.n')"), func(sql.Expr) (Input, error) {
		return Input{Kind: "json", Document: func() (gjson.Result, bool) { return doc, present }, Read: func() any { t.Fatal("literal path should use the parsed document"); return nil }}, nil
	})
	require.NoError(t, err)
	run := p.Runner()
	v, err := run(nil)
	require.NoError(t, err)
	require.Nil(t, v)
	present = true
	v, err = run(nil)
	require.NoError(t, err)
	require.Equal(t, int64(42), v)
}
