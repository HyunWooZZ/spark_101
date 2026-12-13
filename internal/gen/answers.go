package gen

import (
	"slices"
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
