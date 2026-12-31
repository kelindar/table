package integration

import "encoding/json/jsontext"

const (
	numberField  = "number"
	legacyDate   = "date"
	dateTimeType = "DATETIME"
	statusField  = "status"
)

const (
	jsonScore     = `{"score":12.5}`
	jsonPair      = `{"name":"hello","score":12.5}`
	jsonTextField = "text"
	jsonInline    = `{"score":1}`
	jsonBefore    = `{"name":"before","score":1}`
)

func rawJSON(value string) jsontext.Value { return jsontext.Value(value) }
