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
	// Paid revenue per country (the purchase's country), each event once.
	"country_revenue": {
		keys:   []string{"country"},
		values: []string{"revenue_cents", "purchases"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !gen.Paid(e) {
				return "", nil, false
			}
			return e.Country, []int64{*e.AmountCents, 1}, true
		}, 2),
	},
	// Live ops' player stats: paid purchases, cents spent, finished matches.
	"player_stats": {
		keys:   []string{"player_id"},
		values: []string{"purchases", "spent_cents", "matches"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			switch {
			case gen.Paid(e):
				return e.PlayerID, []int64{1, *e.AmountCents, 0}, true
			case e.EventType == gen.MatchEnd:
				return e.PlayerID, []int64{0, 0, 1}, true
			}
			return "", nil, false
		}, 3),
	},
	// The season leaderboard (gen.SeasonXP): XP that decays every day.
	"season_xp": {
		keys:   []string{"player_id"},
		values: []string{"xp"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			s := gen.NewSeasonXP()
			return s.Add, func() referee.Want {
				w := referee.Want{}
				for p, xp := range s.XP {
					w[p] = []int64{xp}
				}
				return w
			}
		},
	},
}

// grouped builds an answer that sums values by key over each event_id's
// first occurrence; f returns an event's key and values, and whether it
// counts at all.
func grouped(f func(gen.Event) (string, []int64, bool), n int) func() (func(time.Time, []gen.Event), func() referee.Want) {
	return func() (func(time.Time, []gen.Event), func() referee.Want) {
		once := gen.NewOnce()
		sums := map[string][]int64{}
		add := func(_ time.Time, events []gen.Event) {
			for _, e := range events {
				key, v, ok := f(e)
				if !ok || !once.First(e) {
					continue
				}
				s, found := sums[key]
				if !found {
					s = make([]int64, n)
					sums[key] = s
				}
				for i := range v {
					s[i] += v[i]
				}
			}
		}
		return add, func() referee.Want { return referee.Want(sums) }
	}
}

func findAnswer(name string) (answer, error) {
	a, ok := answers[name]
	if !ok {
		return answer{}, fmt.Errorf("unknown answer %q in level.yaml", name)
	}
	return a, nil
}
