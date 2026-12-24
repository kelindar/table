package expr

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDateFunctions(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []any
		want any
	}{
		{"datetime", []any{int64(0), "unixepoch"}, time.Unix(0, 0).UTC()},
		{"date", []any{"23:59", "+1 minute"}, "2000-01-02"},
		{"time", []any{"2000-01-01", "-2 hours"}, "22:00:00"},
		{"date", []any{"2024-02-28", "+1 day"}, "2024-02-29"},
		{"strftime", []any{"%Y-%m-%d %H:%M:%S", "2024-02-28T10:00:00+02:00"}, "2024-02-28 08:00:00"},
		{"unixepoch", []any{"1970-01-01"}, int64(0)},
	} {
		got, err := dateCall(tc.name, tc.args)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
	}
}
