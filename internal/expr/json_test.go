package expr

import (
	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/require"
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
