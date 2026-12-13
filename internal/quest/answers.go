package quest

import (
	"fmt"
	"slices"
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
	// Each player's active days (UTC days with any event) and events, each
	// event once.
	"player_activity": {
		keys:   []string{"player_id"},
		values: []string{"active_days", "events"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			once := gen.NewOnce()
			days := map[string]map[string]bool{}
			events := map[string]int64{}
			add := func(date time.Time, ev []gen.Event) {
				d := date.Format("2006-01-02")
				for _, e := range ev {
					if !once.First(e) {
						continue
					}
					if days[e.PlayerID] == nil {
						days[e.PlayerID] = map[string]bool{}
					}
					days[e.PlayerID][d] = true
					events[e.PlayerID]++
				}
			}
			return add, func() referee.Want {
				w := referee.Want{}
				for p, n := range events {
					w[p] = []int64{int64(len(days[p])), n}
				}
				return w
			}
		},
	},
	// Finance's daily revenue for the last 7 days of data only.
	"recent_revenue": {
		keys:   []string{"day"},
		values: []string{"revenue_cents", "purchases"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			rev := gen.NewDailyRevenue()
			return rev.Add, func() referee.Want {
				w := referee.Want{}
				days := rev.Sorted()
				for _, d := range days[max(0, len(days)-7):] {
					w[d.Day] = []int64{d.RevenueCents, d.Purchases}
				}
				return w
			}
		},
	},
	// Each player's total XP (gen.XP, no decay), for players with any.
	"total_xp": {
		keys:   []string{"player_id"},
		values: []string{"xp"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			xp := gen.XP(e)
			return e.PlayerID, []int64{xp}, xp > 0
		}, 1),
	},
	// Paid revenue per player tier (bronze.players), each event once.
	"tier_revenue": {
		keys:   []string{"tier"},
		values: []string{"revenue_cents", "purchases"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !gen.Paid(e) {
				return "", nil, false
			}
			return e.Tier, []int64{*e.AmountCents, 1}, true
		}, 2),
	},
	// Paid revenue per day and country, each event once.
	"country_daily": {
		keys:   []string{"day", "country"},
		values: []string{"revenue_cents", "purchases"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !gen.Paid(e) {
				return "", nil, false
			}
			return e.EventTime.Format("2006-01-02") + "|" + e.Country, []int64{*e.AmountCents, 1}, true
		}, 2),
	},
	// Events per day (each once) by big spenders: players whose paid revenue
	// over the whole data is at least BigSpenderCents.
	"big_spender_days": {
		keys:   []string{"day"},
		values: []string{"events"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			once := gen.NewOnce()
			spent := map[string]int64{}
			daily := map[string]map[string]int64{} // day -> player -> events
			add := func(date time.Time, events []gen.Event) {
				d := date.Format("2006-01-02")
				if daily[d] == nil {
					daily[d] = map[string]int64{}
				}
				for _, e := range events {
					if !once.First(e) {
						continue
					}
					daily[d][e.PlayerID]++
					if gen.Paid(e) {
						spent[e.PlayerID] += *e.AmountCents
					}
				}
			}
			return add, func() referee.Want {
				w := referee.Want{}
				for d, players := range daily {
					var n int64
					for p, events := range players {
						if spent[p] >= BigSpenderCents {
							n += events
						}
					}
					if n > 0 {
						w[d] = []int64{n}
					}
				}
				return w
			}
		},
	},
	// Each player's longest break: the longest time between two consecutive
	// events (each once) on the same UTC day, in whole seconds rounded down,
	// for players with two events on some day.
	"longest_breaks": {
		keys:   []string{"player_id"},
		values: []string{"longest_break_s"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			once := gen.NewOnce()
			longest := map[string]int64{}
			add := func(_ time.Time, events []gen.Event) {
				times := map[string][]int64{}
				for _, e := range events {
					if once.First(e) {
						times[e.PlayerID] = append(times[e.PlayerID], e.EventTime.UnixMicro())
					}
				}
				for p, ts := range times {
					if len(ts) < 2 {
						continue
					}
					slices.Sort(ts)
					var m int64
					for i := 1; i < len(ts); i++ {
						m = max(m, (ts[i]-ts[i-1])/1_000_000)
					}
					if cur, ok := longest[p]; !ok || m > cur {
						longest[p] = m
					}
				}
			}
			return add, func() referee.Want {
				w := referee.Want{}
				for p, m := range longest {
					w[p] = []int64{m}
				}
				return w
			}
		},
	},
	// One row per event (each once), for tables that copy the events: the
	// key is all there is to compare.
	"silver_events": {
		keys:   []string{"event_id"},
		values: []string{},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			return e.EventID, []int64{}, true
		}, 0),
	},
	// Trust and safety's flagged players (FlaggedPlayers): events (each
	// once) and paid cents.
	"flagged_activity": {
		keys:   []string{"player_id"},
		values: []string{"events", "spent_cents"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !slices.Contains(FlaggedPlayers, e.PlayerID) {
				return "", nil, false
			}
			var spent int64
			if gen.Paid(e) {
				spent = *e.AmountCents
			}
			return e.PlayerID, []int64{1, spent}, true
		}, 2),
	},
	// Events per day (each once) by regulars: players with at least
	// RegularEvents events (each once) over the whole data.
	"regular_days": {
		keys:   []string{"day"},
		values: []string{"events"},
		start: func() (func(time.Time, []gen.Event), func() referee.Want) {
			once := gen.NewOnce()
			total := map[string]int64{}
			daily := map[string]map[string]int64{}
			add := func(date time.Time, events []gen.Event) {
				d := date.Format("2006-01-02")
				daily[d] = map[string]int64{}
				for _, e := range events {
					if once.First(e) {
						total[e.PlayerID]++
						daily[d][e.PlayerID]++
					}
				}
			}
			return add, func() referee.Want {
				w := referee.Want{}
				for d, players := range daily {
					var n int64
					for p, events := range players {
						if total[p] >= RegularEvents {
							n += events
						}
					}
					if n > 0 {
						w[d] = []int64{n}
					}
				}
				return w
			}
		},
	},
	// Paid purchases, one row per event: what a streaming copy of them must
	// hold, each exactly once.
	"paid_events": {
		keys:   []string{"event_id"},
		values: []string{"amount_cents"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !gen.Paid(e) {
				return "", nil, false
			}
			return e.EventID, []int64{*e.AmountCents}, true
		}, 1),
	},
	// Paid revenue per catalog item in micros (cents × 10,000), and paid
	// purchases, each event once (L6-3). Every item id is non-numeric.
	"item_revenue": {
		keys:   []string{"item_id"},
		values: []string{"revenue_micros", "purchases"},
		start: grouped(func(e gen.Event) (string, []int64, bool) {
			if !gen.Paid(e) {
				return "", nil, false
			}
			return e.ItemID, []int64{*e.AmountCents * 10_000, 1}, true
		}, 2),
	},
}

// FlaggedPlayers are the accounts trust and safety looks up (L11).
var FlaggedPlayers = []string{"p0001234", "p0007777", "p0015000"}

// RegularEvents is how many events over the whole data make a player a
// regular (L13).
const RegularEvents = 30

// BigSpenderCents is the paid revenue over the whole data that makes a
// player a big spender (L9).
const BigSpenderCents = 20000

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
