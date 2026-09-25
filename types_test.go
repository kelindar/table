package table

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStableFieldTypes(t *testing.T) {
	assert.Equal(t, Type(1), TypeText)
	assert.Equal(t, Type(2), TypeNumber)
	assert.Equal(t, Type(3), TypeDate)
	assert.Equal(t, Type(4), TypeSelect)
}
