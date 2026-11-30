package schedule

import "time"

var localLayouts = []string{"2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02 15:04:05", "2006-01-02 15:04"}

// parseTime reads an RFC 3339 time, or a local date and time in zone.
func parseTime(value string, zone *time.Location) (time.Time, bool) {
	if value == "" || len(value) > 40 {
		return time.Time{}, false
	}
	if t, e := time.Parse(time.RFC3339, value); e == nil {
		return t.In(zone), true
	}
	for _, layout := range localLayouts {
		if t, e := time.ParseInLocation(layout, value, zone); e == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func weekend(t time.Time) bool { return t.Weekday() == time.Saturday || t.Weekday() == time.Sunday }

// advance returns the occurrence after t. Daily, weekdays and weekly runs keep
// the original wall-clock time (wall) across daylight saving changes; hourly
// runs are one hour apart.
func advance(t time.Time, repeat string, wall [3]int) time.Time {
	if repeat == "hourly" {
		return t.Add(time.Hour)
	}
	days := 1
	if repeat == "weekly" {
		days = 7
	}
	day := time.Date(t.Year(), t.Month(), t.Day()+days, 12, 0, 0, 0, t.Location())
	for repeat == "weekdays" && weekend(day) {
		day = day.AddDate(0, 0, 1)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), wall[0], wall[1], wall[2], 0, t.Location())
}

// following returns the first occurrence after now (nil when the schedule
// ends) and how many occurrences were skipped in between.
func following(r *record, now time.Time) (*time.Time, int) {
	if r.Repeat == repeatNone {
		return nil, 0
	}
	zone, _ := LoadZone(r.Timezone)
	at := time.Unix(r.Next, 0).In(zone)
	skipped := 0
	for {
		at = advance(at, r.Repeat, r.Wall)
		if at.Unix() > r.Until {
			return nil, skipped
		}
		if at.After(now) {
			return &at, skipped
		}
		skipped++
	}
}
