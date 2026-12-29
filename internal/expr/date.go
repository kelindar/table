package expr

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

func dateValue(v any) (time.Time, error) {
	switch n := v.(type) {
	case time.Time:
		return n.UTC(), nil
	case int64:
		return time.Unix(n, 0).UTC(), nil
	case string:
		layout := time.RFC3339Nano
		switch {
		case len(n) >= 5 && n[2] == ':':
			// SQLite anchors a standalone clock time to 2000-01-01.
			if len(n) == 5 {
				n += ":00"
			}
			return time.Parse(time.DateTime, "2000-01-01 "+n)
		case len(n) == len(time.DateOnly):
			layout = time.DateOnly
		case len(n) > len(time.DateOnly) && n[len(time.DateOnly)] == ' ':
			layout = time.DateTime
		}
		if date, err := time.Parse(layout, n); err == nil {
			return date.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("expected a date, RFC3339 timestamp or Unix seconds")
}

func dateCall(name string, args []any) (any, error) {
	var format string
	if name == "strftime" {
		var ok bool
		format, ok = args[0].(string)
		if !ok {
			return nil, fmt.Errorf("strftime expects a format string")
		}
		args = args[1:]
	}
	date, err := dateValue(args[0])
	if err != nil {
		return nil, err
	}
	for _, arg := range args[1:] {
		mod, ok := arg.(string)
		if !ok {
			return nil, fmt.Errorf("expected a date modifier")
		}
		mod = strings.ToLower(mod)
		switch mod {
		case "unixepoch", "utc":
		case "start of day":
			date = date.Truncate(24 * time.Hour)
		case "start of month", "start of year":
			date = monthStart(date, mod == "start of year")
		default:
			n, unit, _ := strings.Cut(mod, " ")
			amount, err := strconv.ParseInt(n, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid date modifier %q", mod)
			}
			switch strings.TrimSuffix(unit, "s") {
			case "year":
				date = date.AddDate(int(amount), 0, 0)
			case "month":
				date = date.AddDate(0, int(amount), 0)
			case "day":
				date = date.AddDate(0, 0, int(amount))
			case "hour", "minute", "second":
				delta, err := time.ParseDuration(n + unit[:1])
				if err != nil {
					return nil, err
				}
				date = date.Add(delta)
			default:
				return nil, fmt.Errorf("invalid date modifier %q", mod)
			}
		}
	}
	switch name {
	case "date":
		return date.Format(time.DateOnly), nil
	case "time":
		return date.Format(time.TimeOnly), nil
	case "unixepoch":
		return date.Unix(), nil
	case "julianday":
		return float64(date.Unix())/86400 + float64(date.Nanosecond())/86400e9 + 2440587.5, nil
	case "strftime":
		out := make([]byte, 0, 64)
		for len(format) > 0 {
			prefix, rest, ok := strings.Cut(format, "%")
			out = append(out, prefix...)
			if !ok {
				break
			}
			if rest == "" {
				return nil, fmt.Errorf("incomplete strftime directive")
			}
			format = rest[1:]
			switch rest[0] {
			case '%':
				out = append(out, '%')
			case 's':
				out = strconv.AppendInt(out, date.Unix(), 10)
			case 'w':
				out = append(out, '0'+byte(date.Weekday()))
			default:
				layout := dateLayouts[rest[0]]
				if layout == "" {
					return nil, fmt.Errorf("unsupported strftime directive %%%c", rest[0])
				}
				out = date.AppendFormat(out, layout)
			}
		}
		return string(out), nil
	default:
		return date, nil
	}
}

var dateLayouts = [256]string{'Y': "2006", 'm': "01", 'd': "02", 'H': "15", 'M': "04", 'S': "05", 'f': "05.000", 'j': "002", 'F': time.DateOnly, 'T': time.TimeOnly}

var calendarUnits = map[string]struct {
	width time.Duration
	part  func(time.Time) int
}{
	"year":   {0, time.Time.Year},
	"month":  {0, func(t time.Time) int { return int(t.Month()) }},
	"day":    {24 * time.Hour, time.Time.Day},
	"hour":   {time.Hour, time.Time.Hour},
	"minute": {time.Minute, time.Time.Minute},
	"second": {time.Second, time.Time.Second},
}

func monthStart(x time.Time, year bool) time.Time {
	y, m, _ := x.Date()
	if year {
		m = time.January
	}
	return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
}

func timeDiff(a []any) (any, error) {
	x, err := dateValue(a[0])
	if err != nil {
		return nil, err
	}
	y, err := dateValue(a[1])
	if err != nil {
		return nil, err
	}
	sign := "+"
	if x.Before(y) {
		sign = "-"
	}
	months := (x.Year()-y.Year())*12 + int(x.Month()-y.Month())
	anchor := y.AddDate(0, months, 0)
	switch {
	case sign == "+" && anchor.After(x):
		months--
		anchor = y.AddDate(0, months, 0)
	case sign == "-" && anchor.Before(x):
		months++
		anchor = y.AddDate(0, months, 0)
	}
	if months < 0 {
		months = -months
	}
	d := x.Sub(anchor).Abs()
	return fmt.Sprintf("%s%04d-%02d-%02d %02d:%02d:%02d.%03d", sign, months/12, months%12, d/(24*time.Hour), d/time.Hour%24, d/time.Minute%60, d/time.Second%60, d/time.Millisecond%1000), nil
}

// Calendar operations are UTC. Differences count crossed unit boundaries.
func calendar(name string, a []any) (any, error) {
	unit, _ := a[0].(string)
	unit = strings.ToLower(unit)
	x, err := dateValue(a[1])
	if err != nil {
		return nil, err
	}
	u, ok := calendarUnits[unit]
	if !ok {
		return nil, fmt.Errorf("unknown date unit %q", unit)
	}
	width := u.width
	switch name {
	case "date_part":
		return int64(u.part(x)), nil
	case "date_trunc":
		if width > 0 {
			return x.Truncate(width), nil
		}
		return monthStart(x, unit == "year"), nil
	case "date_diff":
		end, err := dateValue(a[2])
		if err != nil {
			return nil, err
		}
		if width > 0 {
			return (end.Truncate(width).Unix() - x.Truncate(width).Unix()) / int64(width/time.Second), nil
		}
		years := end.Year() - x.Year()
		if unit == "year" {
			return int64(years), nil
		}
		return int64(12*years + int(end.Month()-x.Month())), nil
	default:
		n, ok := a[2].(int64)
		if !ok || n < -1<<31 || n > 1<<31-1 {
			return nil, fmt.Errorf("expected signed 32-bit date offset")
		}
		switch unit {
		case "year":
			return x.AddDate(int(n), 0, 0), nil
		case "month":
			return x.AddDate(0, int(n), 0), nil
		default:
			return time.Unix(x.Unix()+n*int64(width/time.Second), int64(x.Nanosecond())).UTC(), nil
		}
	}
}
