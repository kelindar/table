package expr

import (
	"strings"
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
		{"strftime", []any{"%F %H:%M:%f %j %w %% %s", "1969-12-31 23:59:59.875"}, "1969-12-31 23:59:59.875 365 3 % -1"},
		{"strftime", []any{strings.Repeat("日%Y", 24), "0001-01-01"}, strings.Repeat("日0001", 24)},
		{"strftime", []any{"%T", "2024-02-29  1:02:03.999999999"}, "01:02:03"},
		{"date", []any{"2024-01-01T00:15:00+01:00", "start of month"}, "2023-12-01"},
		{"date", []any{"2024-01-01T00:15:00+01:00", "start of year"}, "2023-01-01"},
	} {
		got, err := dateCall(tc.name, tc.args)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
	}
}

func TestCalendar(t *testing.T) {
	const date = "2024-03-01T00:30:59.123+01:00"
	const feb2 = "2024-02-02"
	for unit, want := range map[string]int64{"year": 2024, "month": 2, "day": 29, "hour": 23, "minute": 30, "second": 59} {
		got, err := calendar("date_part", []any{unit, date})
		require.NoError(t, err)
		assert.Equal(t, want, got, unit)
	}
	for _, tc := range []struct{ x, y, want string }{
		{"2024-03-01", feb2, "+0000-00-28 00:00:00.000"},
		{feb2, "2024-03-01", "-0000-00-28 00:00:00.000"},
		{"2023-01-01", feb2, "-0001-01-01 00:00:00.000"},
	} {
		got, err := timeDiff([]any{tc.x, tc.y})
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
	}
}
