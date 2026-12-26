package gen

import (
	"testing"
	"time"
)

var small = Spec{Seed: 7, Days: 3, Players: 100, EventsPerDay: 2000, DuplicateRatio: 0.05, FailedPaymentRatio: 0.1}

func collect(t *testing.T, s Spec) []Event {
	t.Helper()
	var all []Event
	if err := Generate(s, func(_ time.Time, ev []Event) error { all = append(all, ev...); return nil }); err != nil {
		t.Fatal(err)
	}
	return all
}

func TestGenerateIsDeterministic(t *testing.T) {
	a, b := collect(t, small), collect(t, small)
	if len(a) != len(b) {
		t.Fatalf("lengths differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].EventID != b[i].EventID || !a[i].EventTime.Equal(b[i].EventTime) {
			t.Fatalf("row %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
	other := small
	other.Seed = 8
	if c := collect(t, other); c[0].EventID == a[0].EventID && c[0].EventTime.Equal(a[0].EventTime) {
		t.Fatal("a different seed gave the same first row")
	}
}

func TestDuplicatesKeepTheirDay(t *testing.T) {
	days := map[string]string{}
	dups := 0
	err := Generate(small, func(date time.Time, ev []Event) error {
		for _, e := range ev {
			if e.EventTime.Format("2006-01-02") != date.Format("2006-01-02") {
				t.Fatalf("%s at %s is outside its day %s", e.EventID, e.EventTime, date)
			}
			if d, ok := days[e.EventID]; ok {
				dups++
				if d != date.String() {
					t.Fatalf("duplicate %s crosses days", e.EventID)
				}
			}
			days[e.EventID] = date.String()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if dups == 0 {
		t.Fatal("no duplicates generated")
	}
}

func TestDailyRevenueCountsPaidPurchasesOnce(t *testing.T) {
	rev := NewDailyRevenue()
	all := collect(t, small)
	if err := Generate(small, func(d time.Time, ev []Event) error { rev.Add(d, ev); return nil }); err != nil {
		t.Fatal(err)
	}
	var want int64
	seen := map[string]bool{}
	for _, e := range all {
		if e.EventType == Purchase && e.AmountCents != nil && !seen[e.EventID] {
			seen[e.EventID] = true
			want += *e.AmountCents
		}
	}
	var got int64
	for _, d := range rev.Sorted() {
		got += d.RevenueCents
	}
	if got != want || got == 0 {
		t.Fatalf("revenue = %d, want %d", got, want)
	}
	if len(rev.Days) != small.Days {
		t.Fatalf("%d days, want %d", len(rev.Days), small.Days)
	}
}

func TestBundleRatio(t *testing.T) {
	if small.Hash() != (Spec{Seed: 7, Days: 3, Players: 100, EventsPerDay: 2000, DuplicateRatio: 0.05, FailedPaymentRatio: 0.1, BundleRatio: 0}).Hash() {
		t.Error("a zero bundle_ratio changes the hash, so every lab would write its data again")
	}
	count := func(s Spec) (bundles, purchases int) {
		if err := Generate(s, func(_ time.Time, events []Event) error {
			for _, e := range events {
				if e.EventType == Purchase {
					purchases++
				}
				if Bundle(e) {
					bundles++
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return
	}
	if b, _ := count(small); b != 0 {
		t.Errorf("%d bundles without bundle_ratio, want 0", b)
	}
	s := small
	s.BundleRatio = 0.2
	if b, p := count(s); b < p/10 || b > p*3/10 {
		t.Errorf("%d bundles of %d purchases with bundle_ratio 0.2", b, p)
	}
}
