package main

import (
	"testing"

	"github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
)

func TestBenchmarkSchema(t *testing.T) {
	schema := benchmarkSchema()
	assert.Len(t, schema, 2)
	assert.Equal(t, table.TypeText, schema["name"].Type)
	assert.Equal(t, table.TypeNumber, schema["score"].Type)
}
