package quest

import (
	"testing"
	"time"

	"spark101/internal/gen"
)

var spec = gen.Spec{Seed: 3, Days: 2, Players: 50, EventsPerDay: 3000, DuplicateRatio: 0.05, FailedPaymentRatio: 0.1}

// Every answer must handle every kind of event, including failed payments
// (null amounts) and duplicates, and agree with a direct computation.
func TestAnswersAgreeWithADirectComputation(t *testing.T) {
	var all []gen.Event
	if err := gen.Generate(spec, func(_ time.Time, ev []gen.Event) error { all = append(all, ev...); return nil }); err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string][]int64{"country_revenue": {}, "player_stats": {}}
	seen := map[string]bool{}
	add := func(m map[string][]int64, k string, v ...int64) {
		if m[k] == nil {
			m[k] = make([]int64, len(v))
		}
		for i := range v {
			m[k][i] += v[i]
		}
	}
	for _, e := range all {
		if seen[e.EventID] {
			continue
		}
		seen[e.EventID] = true
		if gen.Paid(e) {
			add(want["country_revenue"], e.Country, *e.AmountCents, 1)
			add(want["player_stats"], e.PlayerID, 1, *e.AmountCents, 0)
		}
		if e.EventType == gen.MatchEnd {
			add(want["player_stats"], e.PlayerID, 0, 0, 1)
		}
	}
	for name, exp := range want {
		a, err := findAnswer(name)
		if err != nil {
			t.Fatal(err)
		}
		feed, got := a.start()
		if err := gen.Generate(spec, func(d time.Time, ev []gen.Event) error { feed(d, ev); return nil }); err != nil {
			t.Fatal(err)
		}
		g := got()
		if len(g) != len(exp) {
			t.Errorf("%s: %d rows, want %d", name, len(g), len(exp))
		}
		for k, v := range exp {
			for i := range v {
				if g[k][i] != v[i] {
					t.Errorf("%s[%s] = %v, want %v", name, k, g[k], v)
					break
				}
			}
		}
	}
}

// Two days by hand: day 1 earns 25, day 2 earns 10; the score decays
// before day 2's XP is added.
func TestSeasonXPDecaysBeforeAddingTheDay(t *testing.T) {
	s := gen.NewSeasonXP()
	ev := func(id, typ string) gen.Event { return gen.Event{EventID: id, PlayerID: "p1", EventType: typ} }
	s.Add(time.Time{}, []gen.Event{ev("a", gen.MatchEnd), ev("b", gen.MatchEnd), ev("b", gen.MatchEnd), ev("c", gen.Login), ev("d", gen.Login), ev("e", gen.Login), ev("f", gen.Login), ev("g", gen.Login)})
	if s.XP["p1"] != 25 {
		t.Fatalf("day 1: %d, want 25", s.XP["p1"])
	}
	s.Add(time.Time{}, []gen.Event{ev("h", gen.MatchEnd)})
	if s.XP["p1"] != 25*9/10+10 {
		t.Fatalf("day 2: %d, want %d", s.XP["p1"], 25*9/10+10)
	}
}
