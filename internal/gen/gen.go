// Package gen writes Partition Studio's raw game events into the lake and
// computes the exact answers levels ask for while it writes them (the
// ledger). Everything is a pure function of a Spec: the same spec gives the
// same rows on every machine and in CI, so data is written once per spec and
// reused by every quest and every CI variant that asks for it.
package gen

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"
)

// Version changes whenever the same Spec would produce different rows; it
// is part of the hash that tells quest to write the data again.
const Version = 2

// Spec describes one dataset.
type Spec struct {
	Seed  uint64 `yaml:"seed" json:"seed"`
	Days  int    `yaml:"days" json:"days"`
	Start string `yaml:"start" json:"start"` // first day, YYYY-MM-DD (UTC)
	// Players is the number of distinct players; EventsPerDay the events
	// generated per day before duplicates are added.
	Players      int `yaml:"players" json:"players"`
	EventsPerDay int `yaml:"events_per_day" json:"events_per_day"`
	// DuplicateRatio is the share of events written twice with the same
	// event_id, as at-least-once pipelines upstream do.
	DuplicateRatio float64 `yaml:"duplicate_ratio" json:"duplicate_ratio"`
	// FailedPaymentRatio is the share of purchases whose payment failed:
	// amount_cents is null and they earn nothing.
	FailedPaymentRatio float64 `yaml:"failed_payment_ratio" json:"failed_payment_ratio"`
	// HotKeyRatio is the share of events that belong to one whale player
	// (p0000000), for the skew levels.
	HotKeyRatio float64 `yaml:"hot_key_ratio" json:"hot_key_ratio"`
	// BundleRatio is the share of purchases that are bundles: their item_id
	// is a plain number, not a store item like "i012" (L6-3). Left out of
	// the hash when zero, so older specs keep their data.
	BundleRatio float64 `yaml:"bundle_ratio" json:"bundle_ratio,omitempty"`
}

// Hash identifies the rows a spec produces.
func (s Spec) Hash() string {
	b, _ := json.Marshal(struct {
		V int
		S Spec
	}{Version, s})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

func (s Spec) start() (time.Time, error) {
	if s.Start == "" {
		return time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), nil
	}
	return time.Parse("2006-01-02", s.Start)
}

// Event types in bronze.events.
const (
	Login    = "login"
	MatchEnd = "match_end"
	Purchase = "purchase"
	Refund   = "refund"
)

// Event is one row of bronze.events.
type Event struct {
	EventID   string
	PlayerID  string
	EventType string
	EventTime time.Time
	// AmountCents is set for purchases and refunds; nil for a failed
	// payment and for other event types.
	AmountCents *int64
	ItemID      string // purchases and refunds
	Country     string
	// Tier is the player's tier from bronze.players; not a column of
	// bronze.events, but answers that join the two need it.
	Tier string
}

// Tiers of bronze.players, from most to least common.
var Tiers = []string{"free", "silver", "gold", "whale"}

// TierOf is player number n's tier: 70% free, 20% silver, 8% gold, 2% whale,
// fixed per player and seed.
func (s Spec) TierOf(n int) string {
	switch h := (uint64(n)*2654435761 + s.Seed*40503) % 100; {
	case h < 70:
		return Tiers[0]
	case h < 90:
		return Tiers[1]
	case h < 98:
		return Tiers[2]
	}
	return Tiers[3]
}

// SignupDay is the day player number n signed up: up to a year before the
// first day of data.
func (s Spec) SignupDay(n int) time.Time {
	start, _ := s.start()
	return start.AddDate(0, 0, -int((uint64(n)*40503+s.Seed)%365)-1)
}

var countries = []string{"KR", "JP", "US", "DE", "BR", "IN", "FR", "GB"}

// prices are item prices in cents; item i costs prices[i % len(prices)].
var prices = []int64{99, 299, 499, 999, 1999, 4999}

// Generate produces the dataset one day at a time, calling day with that
// day's events (duplicates included, in a shuffled order).
func Generate(s Spec, day func(date time.Time, events []Event) error) error {
	start, err := s.start()
	if err != nil {
		return fmt.Errorf("start %q: %w", s.Start, err)
	}
	if s.Players < 1 || s.Days < 1 || s.EventsPerDay < 1 {
		return fmt.Errorf("spec needs players, days, and events_per_day: %+v", s)
	}
	for d := 0; d < s.Days; d++ {
		date := start.AddDate(0, 0, d)
		// One stream per day, so a day's rows do not depend on how many
		// days come before it.
		r := rand.New(rand.NewPCG(s.Seed, uint64(d)))
		events := make([]Event, 0, s.EventsPerDay+int(float64(s.EventsPerDay)*s.DuplicateRatio)+1)
		for i := 0; i < s.EventsPerDay; i++ {
			events = append(events, s.event(r, date, d, i))
		}
		n := len(events)
		for i := 0; i < n; i++ {
			if r.Float64() < s.DuplicateRatio {
				events = append(events, events[i])
			}
		}
		r.Shuffle(len(events), func(i, j int) { events[i], events[j] = events[j], events[i] })
		if err := day(date, events); err != nil {
			return err
		}
	}
	return nil
}

func (s Spec) event(r *rand.Rand, date time.Time, d, i int) Event {
	player := r.IntN(s.Players)
	if s.HotKeyRatio > 0 && r.Float64() < s.HotKeyRatio {
		player = 0
	}
	e := Event{
		EventID:   fmt.Sprintf("e%03d-%07d", d, i),
		PlayerID:  fmt.Sprintf("p%07d", player),
		EventTime: date.Add(time.Duration(r.Int64N(int64(24*time.Hour/time.Microsecond))) * time.Microsecond),
		Country:   countries[player%len(countries)],
		Tier:      s.TierOf(player),
	}
	switch x := r.Float64(); {
	case x < 0.40:
		e.EventType = Login
	case x < 0.80:
		e.EventType = MatchEnd
	case x < 0.97:
		e.EventType = Purchase
	default:
		e.EventType = Refund
	}
	if e.EventType == Purchase || e.EventType == Refund {
		item := r.IntN(60)
		e.ItemID = fmt.Sprintf("i%03d", item)
		if e.EventType == Purchase && s.BundleRatio > 0 && r.Float64() < s.BundleRatio {
			e.ItemID = fmt.Sprintf("%d", 9000+item)
		}
		amount := prices[item%len(prices)]
		if !(e.EventType == Purchase && r.Float64() < s.FailedPaymentRatio) {
			e.AmountCents = &amount
		}
	}
	return e
}
