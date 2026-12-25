// Adapted from Kafka Quest's internal/quest/brief_test.go.
package quest

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"spark101/internal/gen"
)

var guideHeading = regexp.MustCompile(`(?m)^#{2,3} (.+)$`)

// TestBriefsMatchFiles checks what a brief points at: steps name real SLOs
// and have a TODO in the starter, headings exist in the guide and in
// NOTES.md, every TODO in a level's files belongs to a quest (and step) that
// would show it, and every quest has its spoilers.
func TestBriefsMatchFiles(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	bareTodo := regexp.MustCompile(`TODO[^(]`)
	for _, l := range levels {
		todos, err := l.Todos(root)
		if err != nil {
			t.Fatal(err)
		}
		guide, err := os.ReadFile(filepath.Join(root, l.Guide))
		if err != nil {
			t.Fatal(err)
		}
		notes, err := noteHeadings(l.NotesPath())
		if err != nil {
			t.Fatal(err)
		}
		var headings []string
		for _, m := range guideHeading.FindAllStringSubmatch(string(guide), -1) {
			headings = append(headings, m[1])
		}
		known := map[string]bool{}
		for _, q := range l.Quests {
			if len(q.Steps) == 0 {
				known[q.ID] = true
			}
			for _, h := range q.Read {
				if !slices.Contains(headings, h) {
					t.Errorf("%s: read: %s has no heading %q", q.ID, l.Guide, h)
				}
			}
			for _, h := range slices.Concat(q.Predict, q.Answer) {
				if _, ok := notes[h]; !ok {
					t.Errorf("%s: %s has no section %q", q.ID, l.Notes, h)
				}
			}
			if q.Review == "" {
				t.Errorf("%s: no review in spoilers/", q.ID)
			}
			if (q.Type == "mission" || q.Type == "boss") && len(q.Hints) == 0 {
				t.Errorf("%s: no hints in spoilers/", q.ID)
			}
			if len(q.Steps) > 0 && q.Type == "boss" {
				t.Errorf("%s: boss fights have no steps: finding the cause is the exercise", q.ID)
			}
			claimed := map[string]bool{}
			for _, s := range q.Steps {
				tag := q.ID + s.ID
				known[tag] = true
				if s.Title == "" || len(s.SLOs) == 0 {
					t.Errorf("%s: step %q needs a title and slos", q.ID, s.ID)
				}
				if len(places(todos, tag)) == 0 {
					t.Errorf("%s: no TODO(%s) in the level's files", q.ID, tag)
				}
				for _, sli := range s.SLOs {
					if !slices.ContainsFunc(q.SLOs, func(o SLO) bool { return o.SLI == sli }) {
						t.Errorf("%s: step %s names %s, which is not one of the quest's SLOs", q.ID, s.ID, sli)
					}
					if claimed[sli] {
						t.Errorf("%s: two steps name %s", q.ID, sli)
					}
					claimed[sli] = true
				}
			}
			if q.Run != nil {
				for _, c := range q.Run.Chaos {
					if chaosFacts[c.Action] == "" {
						t.Errorf("%s: the brief has no words for chaos action %q", q.ID, c.Action)
					}
				}
			}
			if _, err := Brief(root, l, &q, &QuestRecord{}, true); err != nil {
				t.Errorf("%s: %v", q.ID, err)
			}
		}
		for _, td := range todos {
			if !known[td.Tag] {
				t.Errorf("%s:%d: TODO(%s) belongs to no quest or step", td.File, td.Line, td.Tag)
			}
		}
		starters, err := filepath.Glob(filepath.Join(l.dir, "*.*"))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range starters {
			if filepath.Base(f) == "level.yaml" || filepath.Base(f) == l.Notes {
				continue
			}
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if bareTodo.Match(b) {
				t.Errorf("%s: a TODO without its quest, like TODO(%s-1), is not in any brief", rel(root, f), l.ID)
			}
		}
	}
	for name, a := range answers {
		if a.rule == "" {
			t.Errorf("answer %s has no rule for the brief", name)
		}
	}
}

// writeLevel writes a level with a two-step mission and a boss under a
// temporary root and loads it.
func writeLevel(t *testing.T, spoilers string) (string, []*Level, error) {
	t.Helper()
	root := t.TempDir()
	for name, s := range map[string]string{
		"levels/L9-x/level.yaml": `
id: L9
guide: docs/levels/L9-x.md
notes: NOTES.md
sla: Never late.
quests:
  - id: L9-1
    type: mission
    title: Go
    goal: Do it.
    points: 30
    read: ["1. Files = tasks × partitions they touch"]
    predict: ["L9-1 Prediction"]
    steps:
      - {id: a, title: Fewer files, slos: [output_files]}
      - {id: b, title: No history, slos: [output_snapshots]}
    run:
      program: job.py
      output: finance.daily_revenue
      answer: daily_revenue
      data: {seed: 1, days: 30, players: 20000, events_per_day: 20000, duplicate_ratio: 0.02}
    slos:
      - {sli: wrong_rows, op: "<=", target: 0, unit: rows, why: count all}
      - {sli: output_files, op: "<=", target: 30, unit: files, why: one a day}
      - {sli: output_snapshots, op: "<=", target: 1, unit: snapshots, why: pins files}
  - id: L9-2
    type: boss
    title: Storm
    goal: Survive.
    points: 50
    run:
      kind: sparkapp
      program: job.py
      manifest: app.yaml
      output: silver.events
      answer: silver_events
      timeout: 8m
      chaos: [{on: written, action: kill_server}]
    slos:
      - {sli: output_files, op: "<=", target: 60, unit: files, why: every file costs}
`,
		"levels/L9-x/NOTES.md":   "# L9\n\n## L9-1 Prediction\n\n> How many files?\n",
		"levels/L9-x/job.py":     "# TODO(L9-1a): fewer\n# TODO(L9-1b): expire\n# TODO(L9-1b): and again\n",
		"levels/L9-x/app.yaml":   "# TODO(L9-2): why?\n",
		"spoilers/L9-x.yaml":     spoilers,
		"docs/levels/L9-x.md":    "",
		"k8s/spark-connect.yaml": "",
	} {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	levels, err := LoadLevels(root)
	return root, levels, err
}

const spoilers = "L9-1:\n  hints: [think, look]\n  review: Done well.\nL9-2:\n  review: Survived.\n"

func TestSpoilers(t *testing.T) {
	_, levels, err := writeLevel(t, spoilers)
	if err != nil {
		t.Fatal(err)
	}
	if q := levels[0].Quests[0]; len(q.Hints) != 2 || q.Review != "Done well." {
		t.Errorf("L9-1 has hints %q and review %q", q.Hints, q.Review)
	}
	if _, _, err := writeLevel(t, spoilers+"L9-7:\n  review: Of no quest.\n"); err == nil || !strings.Contains(err.Error(), "L9-7") {
		t.Errorf("spoilers of an unknown quest: got error %v", err)
	}
}

func wantText(t *testing.T, got string, want, not []string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("lacks %q:\n%s", w, got)
		}
	}
	for _, w := range not {
		if strings.Contains(got, w) {
			t.Errorf("should not say %q:\n%s", w, got)
		}
	}
}

func TestBrief(t *testing.T) {
	root, levels, err := writeLevel(t, spoilers)
	if err != nil {
		t.Fatal(err)
	}
	l := levels[0]
	brief := func(q *Quest, rec QuestRecord, full bool) string {
		t.Helper()
		s, err := Brief(root, l, q, &rec, full)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	mission, boss := &l.Quests[0], &l.Quests[1]
	wantText(t, brief(mission, QuestRecord{}, false), []string{
		"The output has at most 30 data files (output_files <= 30 files)\n",
		"The table to write\n   finance.daily_revenue (day, revenue_cents, purchases): One row per UTC day.",
		"1. Read: https://hyunwoozz.github.io/spark_101/quests/L9-1/\n",
		"2. Predict: ⬜ L9-1 Prediction  levels/L9-x/NOTES.md:3\n",
		"a. Fewer files (output_files)\n         levels/L9-x/job.py:1\n",
		"b. No history (output_snapshots)\n         levels/L9-x/job.py:2, 3\n",
		"5. Check: quest check L9-1",
		"Reads bronze.events: about 612,000 rows (30 days × 20,000 events), 20,000 players, 2% of",
		"on the shared Spark Connect server, for at most 5 minutes",
	}, []string{"Never late.", "one a day", "How many files?", "think", "Done well."})
	wantText(t, brief(mission, QuestRecord{}, true), []string{
		"Never late.", "(output_files <= 30 files)\n     why: one a day\n",
		"/levels/L9-x/#1-files-tasks-partitions-they-touch\n", "         How many files?\n",
	}, []string{"think", "Done well."})
	wantText(t, brief(mission, QuestRecord{HintsUsed: 1, Passed: true}, false), []string{"1. think", "Done well."}, []string{"look"})
	wantText(t, brief(boss, QuestRecord{}, false), []string{
		"silver.events: Every event",
		"SparkApplication, in namespace team-finance, for at most 8 minutes",
		`At studio.phase("written"), quest kills the Spark Connect server.`,
		"levels/L9-x/app.yaml:1\n      levels/L9-x/job.py\n",
	}, nil)
}

func TestAdvice(t *testing.T) {
	root, levels, err := writeLevel(t, spoilers)
	if err != nil {
		t.Fatal(err)
	}
	l := levels[0]
	mission, boss := &l.Quests[0], &l.Quests[1]
	for _, c := range []struct {
		name      string
		q         *Quest
		sli       map[string]float64
		want, not []string
	}{
		{"nothing measured", mission, nil, nil, []string{"Steps"}},
		{"one step done", mission, map[string]float64{"completed": 1, "wrong_rows": 0, "output_files": 30, "output_snapshots": 32},
			[]string{"✅ a.", "❌ b.", "output_snapshots is 32 snapshots, want <= 1 snapshots", "job.py:2, 3"}, []string{"job.py:1"}},
		{"a crash proves nothing", mission, map[string]float64{"completed": 0, "wrong_rows": 30, "output_files": 0, "output_snapshots": 32},
			[]string{"❌ in every step: completed is 0", "❌ in every step: wrong_rows is 30", "❔ a.", "❌ b."}, []string{"✅"}},
		{"a boss names the SLO, not the place", boss, map[string]float64{"completed": 1, "output_files": 90},
			[]string{"output_files: every file costs"}, []string{"app.yaml", "completed"}},
		{"a boss that crashed", boss, map[string]float64{"completed": 0}, []string{"completed: Your program must exit", "output_files"}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Advice(root, l, c.q, c.sli)
			if err != nil {
				t.Fatal(err)
			}
			wantText(t, got, c.want, c.not)
		})
	}
}

func TestCurrent(t *testing.T) {
	root, levels, err := writeLevel(t, spoilers)
	if err != nil {
		t.Fatal(err)
	}
	levels[0].Quests = append(levels[0].Quests, Quest{ID: "L9-3"})
	p, err := LoadProgress(root)
	if err != nil {
		t.Fatal(err)
	}
	want := func(id string) {
		t.Helper()
		_, q := Current(levels, p)
		if (q == nil && id != "") || (q != nil && q.ID != id) {
			t.Errorf("current quest is %+v, want %q", q, id)
		}
	}
	logged := func(id string) {
		t.Helper()
		if err := p.Log(Event{Time: time.Unix(0, 0), Kind: "check", Quest: id}); err != nil {
			t.Fatal(err)
		}
	}
	want("L9-1")
	logged("L9-2")
	want("L9-2")
	p.Record("L9-2").Passed = true
	want("L9-3")
	p.Record("L9-3").Passed = true
	want("L9-1") // skipped earlier
	p.Record("L9-1").Passed = true
	want("")
}

func TestDataFacts(t *testing.T) {
	got := dataFacts(gen.Spec{Days: 2, Players: 50, EventsPerDay: 3000, HotKeyRatio: 0.3})
	if want := "bronze.events: about 6,000 rows (2 days × 3,000 events), 50 players, 30% of events by one player"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
