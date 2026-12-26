package gen

import (
	"slices"
	"strconv"
	"time"
)

// DailyRevenue is finance's report: for each UTC day, the revenue and the
// number of purchases, counting each event_id once and only purchases that
// were paid (amount_cents not null). Refunds are reported separately and do
// not reduce revenue.
type DailyRevenue struct {
	Days map[string]*RevenueDay
	seen map[string]bool
}

type RevenueDay struct {
	Day          string // YYYY-MM-DD
	RevenueCents int64
	Purchases    int64
}

func NewDailyRevenue() *DailyRevenue {
	return &DailyRevenue{Days: map[string]*RevenueDay{}, seen: map[string]bool{}}
}

// Add counts one day's events.
func (a *DailyRevenue) Add(date time.Time, events []Event) {
	key := date.Format("2006-01-02")
	day := &RevenueDay{Day: key}
	a.Days[key] = day
	for _, e := range events {
		if e.EventType != Purchase || e.AmountCents == nil || a.seen[e.EventID] {
			continue
		}
		a.seen[e.EventID] = true
		day.RevenueCents += *e.AmountCents
		day.Purchases++
	}
}

// Sorted returns the days in order.
func (a *DailyRevenue) Sorted() []RevenueDay {
	out := make([]RevenueDay, 0, len(a.Days))
	for _, d := range a.Days {
		out = append(out, *d)
	}
	slices.SortFunc(out, func(x, y RevenueDay) int {
		if x.Day < y.Day {
			return -1
		}
		if x.Day > y.Day {
			return 1
		}
		return 0
	})
	return out
}

// Once filters events to each event_id's first occurrence, the way every
// report deduplicates the at-least-once delivery upstream.
type Once struct{ seen map[string]bool }

func NewOnce() *Once { return &Once{seen: map[string]bool{}} }

func (o *Once) First(e Event) bool {
	if o.seen[e.EventID] {
		return false
	}
	o.seen[e.EventID] = true
	return true
}

// Paid reports a purchase that earned money.
func Paid(e Event) bool { return e.EventType == Purchase && e.AmountCents != nil }

// Bundle reports an event on a bundle: its item_id is a plain number.
func Bundle(e Event) bool {
	_, err := strconv.ParseInt(e.ItemID, 10, 64)
	return err == nil
}

// XP is the season experience an event is worth: 1 for a login, 10 for a
// finished match, 5 for a paid purchase, nothing otherwise.
func XP(e Event) int64 {
	switch {
	case e.EventType == Login:
		return 1
	case e.EventType == MatchEnd:
		return 10
	case Paid(e):
		return 5
	}
	return 0
}

// SeasonXP is the season leaderboard: at the end of every UTC day, a
// player's score keeps 90% of itself (integer division: xp * 9 / 10) and
// gains the day's XP (XP, each event once). Days are processed in order, so
// the score is a recurrence that only an iteration over days computes.
// Every player who ever earned XP has a row, even if it decayed to 0.
type SeasonXP struct {
	XP   map[string]int64
	once *Once
}

func NewSeasonXP() *SeasonXP { return &SeasonXP{XP: map[string]int64{}, once: NewOnce()} }

// Add applies one day; Generate calls it for days in order.
func (s *SeasonXP) Add(_ time.Time, events []Event) {
	day := map[string]int64{}
	for _, e := range events {
		if xp := XP(e); xp > 0 && s.once.First(e) {
			day[e.PlayerID] += xp
		}
	}
	for p, xp := range s.XP {
		s.XP[p] = xp * 9 / 10
	}
	for p, xp := range day {
		s.XP[p] += xp
	}
}
