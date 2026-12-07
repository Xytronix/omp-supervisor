package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type cronExpr struct {
	minute, hour, dom, month, dow uint64
	domAny, dowAny                bool
}

var cronMacros = map[string]string{
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
	"@monthly":  "0 0 1 * *",
	"@weekly":   "0 0 * * 0",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@hourly":   "0 * * * *",
}

var cronMonthNames = map[string]int{"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6, "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12}
var cronDayNames = map[string]int{"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6}

func parseCronExpr(text string) (*cronExpr, error) {
	expr := strings.TrimSpace(text)
	if macro, ok := cronMacros[strings.ToLower(expr)]; ok {
		expr = macro
	}
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron expression %q needs 5 fields (minute hour day-of-month month day-of-week) or a macro such as @daily", text)
	}
	var c cronExpr
	var err error
	if c.minute, _, err = parseCronField(fields[0], 0, 59, nil); err != nil {
		return nil, fmt.Errorf("minute: %w", err)
	}
	if c.hour, _, err = parseCronField(fields[1], 0, 23, nil); err != nil {
		return nil, fmt.Errorf("hour: %w", err)
	}
	if c.dom, c.domAny, err = parseCronField(fields[2], 1, 31, nil); err != nil {
		return nil, fmt.Errorf("day of month: %w", err)
	}
	if c.month, _, err = parseCronField(fields[3], 1, 12, cronMonthNames); err != nil {
		return nil, fmt.Errorf("month: %w", err)
	}
	if c.dow, c.dowAny, err = parseCronField(fields[4], 0, 7, cronDayNames); err != nil {
		return nil, fmt.Errorf("day of week: %w", err)
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1
		c.dow &^= 1 << 7
	}
	return &c, nil
}

func parseCronField(field string, min, max int, names map[string]int) (uint64, bool, error) {
	var bits uint64
	any := false
	for _, part := range strings.Split(field, ",") {
		step := 1
		if slash := strings.Index(part, "/"); slash >= 0 {
			n, err := strconv.Atoi(part[slash+1:])
			if err != nil || n < 1 {
				return 0, false, fmt.Errorf("invalid step in %q", part)
			}
			step = n
			part = part[:slash]
		}
		lo, hi := min, max
		switch {
		case part == "*":
			if step == 1 {
				any = true
			}
		case strings.Contains(part, "-"):
			bounds := strings.SplitN(part, "-", 2)
			var err error
			if lo, err = cronValue(bounds[0], names); err != nil {
				return 0, false, err
			}
			if hi, err = cronValue(bounds[1], names); err != nil {
				return 0, false, err
			}
		default:
			v, err := cronValue(part, names)
			if err != nil {
				return 0, false, err
			}
			lo = v
			if step == 1 {
				hi = v
			}
		}
		if lo < min || hi > max || lo > hi {
			return 0, false, fmt.Errorf("%q is outside %d-%d", part, min, max)
		}
		for v := lo; v <= hi; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, any, nil
}

func cronValue(text string, names map[string]int) (int, error) {
	if v, ok := names[strings.ToLower(text)]; ok {
		return v, nil
	}
	v, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("invalid value %q", text)
	}
	return v, nil
}

func (c *cronExpr) dayMatches(t time.Time) bool {
	dom := c.dom&(1<<uint(t.Day())) != 0
	dow := c.dow&(1<<uint(t.Weekday())) != 0
	if c.domAny || c.dowAny {
		return dom && dow
	}
	return dom || dow
}

func (c *cronExpr) next(after time.Time) time.Time {
	loc := after.Location()
	t := after.Truncate(time.Minute).Add(time.Minute)
	limit := after.AddDate(5, 0, 0)
	for t.Before(limit) {
		if c.month&(1<<uint(t.Month())) == 0 {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, loc)
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc)
			continue
		}
		if c.hour&(1<<uint(t.Hour())) == 0 {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, loc)
			continue
		}
		if c.minute&(1<<uint(t.Minute())) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

type CronSchedule struct {
	Kind  string    `json:"kind"`
	Expr  string    `json:"expr,omitempty"`
	Every string    `json:"every,omitempty"`
	At    time.Time `json:"at,omitempty"`
	TZ    string    `json:"tz,omitempty"`
}

var intervalPart = regexp.MustCompile(`(\d+)(d|h|m|s)`)

func parseInterval(text string) (time.Duration, error) {
	value := strings.ToLower(strings.TrimSpace(text))
	parts := intervalPart.FindAllStringSubmatch(value, -1)
	if len(parts) == 0 || strings.Join(intervalPart.FindAllString(value, -1), "") != value {
		return 0, fmt.Errorf("invalid interval %q: use units d, h, m, s (e.g. 2m, 1h30m, 1d)", text)
	}
	var total time.Duration
	units := map[string]time.Duration{"d": 24 * time.Hour, "h": time.Hour, "m": time.Minute, "s": time.Second}
	for _, part := range parts {
		n, err := strconv.Atoi(part[1])
		if err != nil {
			return 0, fmt.Errorf("invalid interval %q", text)
		}
		total += time.Duration(n) * units[part[2]]
	}
	if total < time.Minute {
		return 0, fmt.Errorf("interval %q is shorter than the 1m minimum", text)
	}
	return total, nil
}

func (s CronSchedule) location() *time.Location {
	if s.TZ != "" {
		if loc, err := time.LoadLocation(s.TZ); err == nil {
			return loc
		}
	}
	return time.Local
}

var clockPattern = regexp.MustCompile(`^(\d{1,2}):(\d{2})$`)

func parseCronSchedule(text, tz string, now time.Time) (CronSchedule, error) {
	spec := strings.TrimSpace(text)
	if tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return CronSchedule{}, fmt.Errorf("unknown time zone %q", tz)
		}
	}
	sched := CronSchedule{TZ: tz}
	loc := sched.location()
	lower := strings.ToLower(spec)
	head, rest, _ := strings.Cut(spec, " ")
	rest = strings.TrimSpace(rest)
	switch strings.ToLower(head) {
	case "every":
		if _, err := parseInterval(rest); err != nil {
			return CronSchedule{}, err
		}
		sched.Kind, sched.Every = "every", strings.ToLower(rest)
		return sched, nil
	case "in":
		d, err := parseInterval(rest)
		if err != nil {
			return CronSchedule{}, err
		}
		sched.Kind, sched.At = "at", now.Add(d)
		return sched, nil
	case "at":
		at, err := parseAt(rest, loc, now)
		if err != nil {
			return CronSchedule{}, err
		}
		sched.Kind, sched.At = "at", at
		return sched, nil
	case "cron":
		spec = rest
		lower = strings.ToLower(spec)
	}
	if _, err := time.Parse(time.RFC3339, spec); err == nil {
		at, _ := parseAt(spec, loc, now)
		sched.Kind, sched.At = "at", at
		return sched, nil
	}
	if _, ok := cronMacros[lower]; ok || len(strings.Fields(spec)) == 5 {
		if _, err := parseCronExpr(spec); err != nil {
			return CronSchedule{}, err
		}
		sched.Kind, sched.Expr = "cron", spec
		return sched, nil
	}
	return CronSchedule{}, fmt.Errorf("unknown schedule %q: use `every 2m`, `in 2h`, `at 2026-12-08T09:00:00Z`, `at 14:05`, `cron */5 * * * *` or `@daily`", text)
}

func parseAt(text string, loc *time.Location, now time.Time) (time.Time, error) {
	value := strings.TrimSpace(text)
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		return t, nil
	}
	for _, layout := range []string{"2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02T15:04:05"} {
		if t, err := time.ParseInLocation(layout, value, loc); err == nil {
			return t, nil
		}
	}
	if m := clockPattern.FindStringSubmatch(value); m != nil {
		hour, _ := strconv.Atoi(m[1])
		minute, _ := strconv.Atoi(m[2])
		if hour > 23 || minute > 59 {
			return time.Time{}, fmt.Errorf("invalid clock time %q", text)
		}
		local := now.In(loc)
		t := time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, loc)
		if !t.After(now) {
			t = time.Date(local.Year(), local.Month(), local.Day()+1, hour, minute, 0, 0, loc)
		}
		return t, nil
	}
	return time.Time{}, fmt.Errorf("invalid time %q: use RFC 3339, YYYY-MM-DD HH:MM or HH:MM", text)
}

func (s CronSchedule) nextAfter(after, anchor time.Time) time.Time {
	switch s.Kind {
	case "cron":
		expr, err := parseCronExpr(s.Expr)
		if err != nil {
			return time.Time{}
		}
		return expr.next(after.In(s.location()))
	case "every":
		d, err := parseInterval(s.Every)
		if err != nil {
			return time.Time{}
		}
		if after.Before(anchor) {
			return anchor.Add(d)
		}
		k := after.Sub(anchor)/d + 1
		return anchor.Add(k * d)
	case "at":
		if s.At.After(after) {
			return s.At
		}
	}
	return time.Time{}
}

func (s CronSchedule) grace(at time.Time) time.Duration {
	period := time.Duration(0)
	switch s.Kind {
	case "every":
		period, _ = parseInterval(s.Every)
	case "cron":
		first := s.nextAfter(at, at)
		if second := s.nextAfter(first, at); !first.IsZero() && !second.IsZero() {
			period = second.Sub(first)
		}
	}
	g := period / 2
	if g < 2*time.Minute {
		g = 2 * time.Minute
	}
	if g > 2*time.Hour {
		g = 2 * time.Hour
	}
	return g
}

func (s CronSchedule) String() string {
	switch s.Kind {
	case "cron":
		return "cron " + s.Expr
	case "every":
		return "every " + s.Every
	case "at":
		return "at " + s.At.Format(time.RFC3339)
	}
	return s.Kind
}
