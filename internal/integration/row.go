package integration

import (
	"context"
	"encoding/json/jsontext"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	numberField  = "number"
	legacyDate   = "date"
	dateTimeType = "DATETIME"
	statusField  = "status"
)

func editableRow(t *testing.T, fields api.Schema) api.Row {
	t.Helper()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/edits", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(t.Context(), t, store, "items", fields)
	row, receipt := items.Insert(t.Context(), func(*api.Row) error { return nil })
	require.NoError(t, receipt.Wait())
	return row
}

const (
	jsonScore     = `{"score":12.5}`
	jsonPair      = `{"name":"hello","score":12.5}`
	jsonTextField = "text"
	jsonInline    = `{"score":1}`
	jsonBefore    = `{"name":"before","score":1}`
)

func rawJSON(value string) jsontext.Value { return jsontext.Value(value) }
