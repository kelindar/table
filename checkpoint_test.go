package table

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckpointMerge(t *testing.T) {
	old := stamp{Physical: 1, Actor: "a"}
	newerExistence := stamp{Physical: 3, Actor: "b"}
	newerField := stamp{Physical: 2, Actor: "c"}
	current := recordState{
		Exists: true, Existence: newerExistence,
		Fields: map[string]stampedValue{"name": {Stamp: old, Value: cell{Type: TypeText, Text: "old"}}},
	}
	incoming := recordState{
		Exists: false, Existence: old,
		Fields: map[string]stampedValue{"name": {Stamp: newerField, Value: cell{Type: TypeText, Text: "new"}}},
	}

	merged := mergeRecordState(current, incoming)
	assert.True(t, merged.Exists)
	assert.Equal(t, newerExistence, merged.Existence)
	assert.Equal(t, "new", merged.Fields["name"].Value.Text)
	assert.Equal(t, newerField, merged.Fields["name"].Stamp)
}
