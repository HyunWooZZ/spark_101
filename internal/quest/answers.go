package quest

import (
	"fmt"
	"time"

	"spark101/internal/gen"
	"spark101/internal/referee"
)

// An answer is a ledger a report's output must match: its key and value
// columns, and how to compute it from the generated events.
type answer struct {
	keys, values []string
	// start returns the function that sees every generated day, and the
	// function that returns the expected table once all days were seen.
	start func() (func(time.Time, []gen.Event), func() referee.Want)
}

var answers = map[string]answer{
	// Rows of bronze.events per event type, duplicates included: what is in
	// the table, not what happened.
	"event_counts": {
		keys:   []string{"event_type"},
		values: []string{"events"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			counts := map[string]int64{}
			add := func(_ time.Time, events []gen.Event) {
				for _, e := range events {
					counts[e.EventType]++
				}
			}
			return add, func() referee.Want {
				w := referee.Want{}
				for k, v := range counts {
					w[k] = []int64{v}
				}
				return w
			}
		},
	},
	// Finance's daily revenue (gen.DailyRevenue).
	"daily_revenue": {
		keys:   []string{"day"},
		values: []string{"revenue_cents", "purchases"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			rev := gen.NewDailyRevenue()
			return rev.Add, func() referee.Want {
				w := referee.Want{}
				for _, d := range rev.Sorted() {
					w[d.Day] = []int64{d.RevenueCents, d.Purchases}
				}
				return w
			}
		},
	},
}

func findAnswer(name string) (answer, error) {
	a, ok := answers[name]
	if !ok {
		return answer{}, fmt.Errorf("unknown answer %q in level.yaml", name)
	}
	return a, nil
}
