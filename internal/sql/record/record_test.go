package record

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestJSONOrdering(t *testing.T) {
	for _, tc := range []struct {
		i    int64
		f    float64
		want int
	}{
		{2, 1.5, 1}, {1, 1.5, -1}, {-2, -1.5, -1}, {-1, -1.5, 1}, {1, 1, 0}, {9007199254740993, 9007199254740992, 1},
	} {
		i, f := ScalarValue(tc.i), ScalarValue(tc.f)
		assert.Equal(t, tc.want, Direction{}.Compare(i, f))
		assert.Equal(t, -tc.want, Direction{}.Compare(f, i))
	}
}
