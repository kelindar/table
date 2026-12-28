package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClickBench(t *testing.T) {
	const stream = `{"schema":{"UserID":"INTEGER","SearchPhrase":"TEXT"},"rows":3}
{"UserID":435090932899640449,"SearchPhrase":"café"}
{"UserID":435090932899640448,"SearchPhrase":""}
{"UserID":435090932899640449,"SearchPhrase":"café"}
"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY UserID"
"SELECT UserID FROM hits WHERE UserID = 0"
`
	var out bytes.Buffer
	clickbench(strings.NewReader(stream), &out)
	in := json.NewDecoder(&out)
	for _, want := range []string{`[[435090932899640448,"",1],[435090932899640449,"café",2]]`, `[]`} {
		var got [4]json.RawMessage
		require.NoError(t, in.Decode(&got))
		require.Equal(t, want, string(got[0]))
		for _, metric := range got[1:] {
			require.NotEmpty(t, metric)
		}
	}
}
