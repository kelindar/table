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
	case int:
		return time.Unix(int64(n), 0).UTC(), nil
	case string:
		// SQLite anchors a standalone clock time to 2000-01-01.
		if len(n) >= 5 && n[2] == ':' {
			if len(n) == 5 {
				n += ":00"
			}
			return time.Parse(time.DateTime, "2000-01-01 "+n)
		}
		for _, layout := range []string{time.RFC3339Nano, time.DateTime, time.DateOnly} {
			if date, err := time.Parse(layout, n); err == nil {
				return date.UTC(), nil
			}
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
		case "start of month":
			date = time.Date(date.Year(), date.Month(), 1, 0, 0, 0, 0, time.UTC)
		case "start of year":
			date = time.Date(date.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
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
		var out strings.Builder
		for len(format) > 0 {
			prefix, rest, ok := strings.Cut(format, "%")
			out.WriteString(prefix)
			if !ok {
				break
			}
			if rest == "" {
				return nil, fmt.Errorf("incomplete strftime directive")
			}
			format = rest[1:]
			switch rest[0] {
			case '%':
				out.WriteByte('%')
			case 's':
				out.WriteString(strconv.FormatInt(date.Unix(), 10))
			case 'w':
				out.WriteByte('0' + byte(date.Weekday()))
			default:
				layout := dateLayouts[rest[0]]
				if layout == "" {
					return nil, fmt.Errorf("unsupported strftime directive %%%c", rest[0])
				}
				out.WriteString(date.Format(layout))
			}
		}
		return out.String(), nil
	default:
		return date, nil
	}
}

var dateLayouts = map[byte]string{'Y': "2006", 'm': "01", 'd': "02", 'H': "15", 'M': "04", 'S': "05", 'f': "05.000", 'j': "002", 'F': time.DateOnly, 'T': time.TimeOnly}

// Calendar operations are UTC. Differences count crossed unit boundaries.
func calendar(name string, a []any) (any, error) {
	if name == "timediff" {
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
		if sign == "+" && anchor.After(x) {
			months--
			anchor = y.AddDate(0, months, 0)
		}
		if sign == "-" && anchor.Before(x) {
			months++
			anchor = y.AddDate(0, months, 0)
		}
		if months < 0 {
			months = -months
		}
		d := x.Sub(anchor).Abs()
		return fmt.Sprintf("%s%04d-%02d-%02d %02d:%02d:%02d.%03d", sign, months/12, months%12, d/(24*time.Hour), d/time.Hour%24, d/time.Minute%60, d/time.Second%60, d/time.Millisecond%1000), nil
	}
	unit, _ := a[0].(string)
	unit = strings.ToLower(unit)
	x, err := dateValue(a[1])
	if err != nil {
		return nil, err
	}
	y, m, d := x.Date()
	h, mi, s := x.Clock()
	var part int
	var width time.Duration
	switch unit {
	case "year":
		part = y
		m = 1
		d = 1
	case "month":
		part = int(m)
		d = 1
	case "day":
		part = d
		width = 24 * time.Hour
	case "hour":
		part = h
		width = time.Hour
	case "minute":
		part = mi
		width = time.Minute
	case "second":
		part = s
		width = time.Second
	default:
		return nil, fmt.Errorf("unknown date unit %q", unit)
	}
	switch name {
	case "date_part":
		return int64(part), nil
	case "date_trunc":
		if width > 0 {
			return x.Truncate(width), nil
		}
		return time.Date(y, m, d, 0, 0, 0, 0, time.UTC), nil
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
		if i, isInt := a[2].(int); isInt {
			n, ok = int64(i), true
		}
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
