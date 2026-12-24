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
