package sql

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDistanceInput(t *testing.T) {
	d := distanceInput{arg: []float32{1, 2}}
	assert.True(t, d.equal([]float32{1, 2}))
	assert.False(t, d.equal([]float32{1, 3}))
	assert.False(t, d.equal("text"))
	d.arg = "text"
	assert.True(t, d.equal("text"))
	assert.False(t, d.equal([]float32{1, 2}))
}
