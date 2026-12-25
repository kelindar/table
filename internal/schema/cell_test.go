package schema

import (
	"encoding/json/jsontext"
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConversion(t *testing.T) {
	_, ok := (Cell{Type: Real, Number: math.NaN()}).As[jsontext.Value]()
	assert.False(t, ok)
	_, ok = (Cell{Type: Text, Text: "true"}).As[bool]()
	assert.False(t, ok)
	_, ok = numberAs[complex64](1)
	assert.False(t, ok)
}

func TestRealLimits(t *testing.T) {
	for _, tc := range []struct {
		value            float64
		signed, unsigned bool
	}{
		{-0x1p63, true, false}, {-0.5, false, false}, {0, true, true},
		{0x1p63, false, true}, {0x1p64, false, false},
	} {
		t.Run(strconv.FormatFloat(tc.value, 'g', -1, 64), func(t *testing.T) {
			n, ok := numberAs[int64](tc.value)
			assert.Equal(t, tc.signed, ok)
			if ok {
				assert.Equal(t, tc.value, float64(n))
			}
			u, ok := numberAs[uint64](tc.value)
			assert.Equal(t, tc.unsigned, ok)
			if ok {
				assert.Equal(t, tc.value, float64(u))
			}
		})
	}
}
