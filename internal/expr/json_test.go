package expr

import (
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestDocuments(t *testing.T) {
	const original = `{"x":1}`
	for q, want := range map[string]string{
		`json_remove('{"x":1}','$.missing')`:             original,
		`json_replace('{"x":1}','$',json_array(2))`:      `[2]`,
		`json_insert('{"x":1}','$',2)`:                   original,
		`json_insert('{"x":1}','$.x',2)`:                 original,
		`json_replace('{"x":1}','$.x',2)`:                `{"x":2}`,
		`json_set('{"x":1}','$.x',3)`:                    `{"x":3}`,
		`json_set('[1,2]','$[#]',3)`:                     `[1,2,3]`,
		`json_set('[]','$.x',3)`:                         `[]`,
		`json_remove('[1,2,3]','$[1]','$[0]')`:           `[3]`,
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
	doc := gjson.Parse(`{"n":42,"items":[null,true]}`)
	for q, want := range map[string]any{
		"json_extract(doc,'$.n')":          int64(42),
		"doc ->> '$.n'":                    int64(42),
		"json_extract(doc,'$.items[1]')":   true,
		"json_type(doc)":                   "object",
		"json_type(doc,'$.n')":             kindInteger,
		"json_type(doc,'$.items')":         "array",
		"json_array_length(doc,'$.items')": int64(2),
		"json_array_length(doc)":           int64(0),
		"json_exists(doc,'$.items[0]')":    true,
		"json_exists(doc,'$.missing')":     false,
	} {
		var present bool
		p, err := Compile(sql.MustParseExprString(q), func(sql.Expr) (Input, error) {
			return Input{Kind: "json", Document: func() (gjson.Result, bool) { return doc, present }, Read: func() any { t.Fatal("literal path should use the parsed document"); return nil }}, nil
		})
		require.NoError(t, err)
		run := p.Runner()
		v, err := run(nil)
		require.NoError(t, err, q)
		require.Nil(t, v, q)
		present = true
		v, err = run(nil)
		require.NoError(t, err, q)
		require.Equal(t, want, v, q)
	}
}

func TestInvalidMutationPaths(t *testing.T) {
	for _, path := range []string{"missing", "$[", "$.a[bad]", "$.0", "$.a:b", "$.*", "$.a.", "$.x[4294967296]"} {
		_, err := mutationPath(path, []byte("{}"), false)
		require.Error(t, err, path)
	}
}

func TestInvalidStoredPath(t *testing.T) {
	var present bool
	p, err := Compile(sql.MustParseExprString("json_extract(doc,'$.*')"), func(sql.Expr) (Input, error) {
		return Input{Kind: "json", Read: func() any { return nil }, Document: func() (gjson.Result, bool) {
			return gjson.Parse(`{"a":1}`), present
		}}, nil
	})
	require.NoError(t, err)
	run := p.Runner()
	v, err := run(nil)
	require.NoError(t, err)
	require.Nil(t, v)
	present = true
	_, err = run(nil)
	require.ErrorContains(t, err, "invalid JSON field")
}
