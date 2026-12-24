// Adapted from Kafka Quest's internal/quest/brief.go.
package quest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"spark101/internal/gen"
)

// A brief is what `quest show` prints: everything a learner needs while
// working on one quest, on one screen. What can be read from the level files
// and the referee (the data, the tables and their rules, the failures, the
// SLOs, where the TODOs are) is, so it cannot drift from what `quest check`
// plays and grades.

// guideSite is where the docs workflow publishes docs/ (mkdocs.yml, site_url).
const guideSite = "https://hyunwoozz.github.io/spark_101/"

// Icons mark quest types in `quest status` and `quest show`.
var Icons = map[string]string{"tutorial": "🟢", "mission": "🔵", "boss": "💀", "quiz": "🧠", "exploration": "🗺️", "story": "🎤"}

// Todo is one TODO(<tag>) comment in a level's files.
type Todo struct {
	Tag  string // quest ID, plus the step's ID if it has one: L19-1b
	File string // relative to the repository root
	Line int
}

var todoTag = regexp.MustCompile(`TODO\((L\d+-\d+[a-z]?)\)`)

// Todos lists the TODOs left in the level's files, in file and line order.
// Learners delete them as they go, so a quest may have none.
func (l *Level) Todos(root string) ([]Todo, error) {
	var todos []Todo
	err := filepath.WalkDir(l.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "__pycache__" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == "level.yaml" || d.Name() == l.Notes {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range todoTag.FindAllStringSubmatch(line, -1) {
				todos = append(todos, Todo{Tag: m[1], File: rel(root, p), Line: i + 1})
			}
		}
		return nil
	})
	return todos, err
}

// places returns where tag's TODOs are, one entry per file: "job.py:16, 28".
func places(todos []Todo, tag string) []string {
	var at []string
	file := ""
	for _, t := range todos {
		if t.Tag != tag {
			continue
		}
		if t.File == file {
			at[len(at)-1] += fmt.Sprintf(", %d", t.Line)
			continue
		}
		file = t.File
		at = append(at, fmt.Sprintf("%s:%d", t.File, t.Line))
	}
	return at
}

// files returns every file a quest runs from the learner, with the lines of
// its TODOs. A file without one is listed too: the fix may be there (in
// L16-2 it is in the manifest, and the TODOs are in the program).
func (l *Level) files(root string, q *Quest, todos []Todo) []string {
	at := places(todos, q.ID)
	if q.Run == nil {
		return at
	}
	for _, f := range []string{q.Run.Program, q.Run.Manifest} {
		if f == "" {
			continue
		}
		path := rel(root, filepath.Join(l.dir, f))
		if !slices.ContainsFunc(at, func(a string) bool { return strings.HasPrefix(a, path+":") }) {
			at = append(at, path)
		}
	}
	return at
}

// Brief renders a quest for `quest show`. full adds the level's SLA and why
// each SLO has its target.
func Brief(root string, l *Level, q *Quest, rec *QuestRecord, full bool) (string, error) {
	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	notes, err := noteHeadings(l.NotesPath())
	if err != nil {
		return "", err
	}
	written, err := readNotes(l.NotesPath())
	if err != nil {
		return "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s · %s (%s, %d pts)\n\n%s\n", Icons[q.Type], q.ID, q.Title, q.Type, q.Points, strings.TrimSpace(q.Goal))
	if q.Run != nil {
		facts, err := runFacts(q.Run)
		if err != nil {
			return "", fmt.Errorf("%s: %w", q.ID, err)
		}
		b.WriteString("\n🎮 The run\n" + facts)
	}

	b.WriteString("\n📖 Read first\n")
	if len(q.Read) == 0 {
		fmt.Fprintf(&b, "   %s\n", guideURL(l.Guide, ""))
	}
	for _, h := range q.Read {
		fmt.Fprintf(&b, "   %s\n      %s\n", h, guideURL(l.Guide, h))
	}

	writeNotes := func(title string, headings []string, prompt bool) {
		if len(headings) > 0 {
			b.WriteString(title)
		}
		for _, h := range headings {
			mark := "⬜"
			if written[h] != "" {
				mark = "✅"
			}
			fmt.Fprintf(&b, "   %s %s  %s:%d\n", mark, h, rel(root, l.NotesPath()), notes[h].line)
			if prompt && written[h] == "" && notes[h].prompt != "" {
				fmt.Fprintf(&b, "      %s\n", strings.ReplaceAll(notes[h].prompt, "\n", "\n      "))
			}
		}
	}
	writeNotes("\n📝 Predict before you run\n", q.Predict, true)

	writeSLO := func(prefix string, s SLO) {
		fmt.Fprintf(&b, "%s%s\n", prefix, s)
		if full {
			b.WriteString(wrap(strings.Repeat(" ", len([]rune(prefix))+3), "why: "+s.Why))
		}
	}
	if len(q.Steps) > 0 {
		b.WriteString("\n🪜 Steps (quest check after each one shows which are done)\n")
		for _, s := range q.Steps {
			fmt.Fprintf(&b, "   %s. %s\n", s.ID, s.Title)
			for _, slo := range q.SLOs {
				if slices.Contains(s.SLOs, slo.SLI) {
					writeSLO("      🎯 ", slo)
				}
			}
			for _, at := range places(todos, q.ID+s.ID) {
				fmt.Fprintf(&b, "      ✏️  %s\n", at)
			}
		}
		if shared := q.sharedSLOs(); len(shared) > 0 {
			b.WriteString("   In every step\n")
			for _, slo := range shared {
				writeSLO("      🎯 ", slo)
			}
		}
	} else {
		if len(q.SLOs) > 0 {
			b.WriteString("\n🎯 SLOs (how you are graded)\n")
			for _, slo := range q.SLOs {
				writeSLO("   ", slo)
			}
		}
		if at := l.files(root, q, todos); len(at) > 0 {
			fmt.Fprintf(&b, "\n✏️  Your files (:lines are the TODOs)\n   %s\n", strings.Join(at, "\n   "))
		}
	}

	if full && l.SLA != "" {
		fmt.Fprintf(&b, "\n📜 SLA (the promise this level must keep)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(l.SLA), "\n", "\n   "))
	}

	writeNotes("\n📝 Write to pass\n", q.Answer, false)

	if rec.HintsUsed > 0 {
		b.WriteString("\n💡 Hints revealed so far\n")
		for i := 0; i < rec.HintsUsed && i < len(q.Hints); i++ {
			fmt.Fprintf(&b, "   %d. %s\n", i+1, strings.ReplaceAll(strings.TrimSpace(q.Hints[i]), "\n", "\n      "))
		}
	}
	if rec.Passed && q.Review != "" {
		fmt.Fprintf(&b, "\n🔍 Review (you passed)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(q.Review), "\n", "\n   "))
	}
	fmt.Fprintf(&b, "\n▶ quest check %s", q.ID)
	if len(q.Hints) > rec.HintsUsed {
		fmt.Fprintf(&b, "\n  Stuck: quest hint %s", q.ID)
	}
	if !full && (l.SLA != "" || len(q.SLOs) > 0) {
		fmt.Fprintf(&b, "\n  The SLA, and why each SLO: quest show %s --full", q.ID)
	}
	b.WriteString("\n")
	return b.String(), nil
}

// Advice says what to look at after a check that did not pass: for a quest
// with steps, which are done and where the next one's code is; otherwise why
// each missed SLO matters. Boss fights have no steps on purpose: finding the
// cause is the exercise. It is empty when no SLO was missed.
func Advice(root string, l *Level, q *Quest, sli map[string]float64) (string, error) {
	if sli == nil {
		return "", nil
	}
	missed := func(slos []SLO) (out []SLO) {
		for _, s := range slos {
			if v, ok := sli[s.SLI]; !ok || !s.Met(v) {
				out = append(out, s)
			}
		}
		return out
	}
	var b strings.Builder
	if len(q.Steps) == 0 {
		if m := missed(append([]SLO{completedSLO}, q.SLOs...)); len(m) > 0 {
			b.WriteString("\n🎯 Missed\n")
			for _, s := range m {
				b.WriteString(wrap("   ", s.SLI+": "+s.Why))
			}
		}
		return b.String(), nil
	}

	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	// A step whose own SLO holds is only done if the run as a whole is sound:
	// a program that writes nothing leaves no small files either.
	shared := missed(append([]SLO{completedSLO}, q.sharedSLOs()...))
	b.WriteString("\n🪜 Steps\n")
	for _, s := range shared {
		fmt.Fprintf(&b, "   ❌ in every step: %s\n", s.measured(sli))
	}
	for _, st := range q.Steps {
		var own []SLO
		for _, s := range q.SLOs {
			if slices.Contains(st.SLOs, s.SLI) {
				own = append(own, s)
			}
		}
		m := missed(own)
		switch {
		case len(m) > 0:
			fmt.Fprintf(&b, "   ❌ %s. %s\n", st.ID, st.Title)
			for _, s := range m {
				fmt.Fprintf(&b, "      %s\n", s.measured(sli))
			}
			for _, at := range places(todos, q.ID+st.ID) {
				fmt.Fprintf(&b, "      ✏️  %s\n", at)
			}
		case len(shared) > 0:
			fmt.Fprintf(&b, "   ❔ %s. %s (not proven until every step's SLOs hold)\n", st.ID, st.Title)
		default:
			fmt.Fprintf(&b, "   ✅ %s. %s\n", st.ID, st.Title)
		}
	}
	return b.String(), nil
}

// Current returns the quest the learner is on: the one they last checked or
// took a hint for, or, once that is passed, the next one not passed yet. It
// is nil when every quest is passed.
func Current(levels []*Level, p *Progress) (*Level, *Quest) {
	last := p.lastQuest()
	var firstL *Level
	var firstQ *Quest
	after := false
	for _, l := range levels {
		for i := range l.Quests {
			q := &l.Quests[i]
			after = after || q.ID == last
			if r, ok := p.Quests[q.ID]; ok && r.Passed {
				continue
			}
			if after {
				return l, q
			}
			if firstQ == nil {
				firstL, firstQ = l, q
			}
		}
	}
	return firstL, firstQ
}

// lastQuest returns the quest of the newest event in history.jsonl.
func (p *Progress) lastQuest() string {
	f, err := os.Open(filepath.Join(filepath.Dir(p.path), "history.jsonl"))
	if err != nil {
		return ""
	}
	defer f.Close()
	last := ""
	for sc := bufio.NewScanner(f); sc.Scan(); {
		var e Event
		if json.Unmarshal(sc.Bytes(), &e) == nil && e.Quest != "" {
			last = e.Quest
		}
	}
	return last
}

// sharedSLOs are the SLOs no step claims: they must hold in every step.
func (q *Quest) sharedSLOs() []SLO {
	var out []SLO
	for _, s := range q.SLOs {
		if !slices.ContainsFunc(q.Steps, func(st Step) bool { return slices.Contains(st.SLOs, s.SLI) }) {
			out = append(out, s)
		}
	}
	return out
}

func (s SLO) String() string {
	return fmt.Sprintf("%s %s %s", s.SLI, s.Op, format(s.Target, s.Unit))
}

func (s SLO) measured(sli map[string]float64) string {
	v, ok := sli[s.SLI]
	if !ok {
		return fmt.Sprintf("%s was not measured, want %s %s", s.SLI, s.Op, format(s.Target, s.Unit))
	}
	return fmt.Sprintf("%s is %s, want %s %s", s.SLI, format(v, s.Unit), s.Op, format(s.Target, s.Unit))
}

// runFacts describes a run from its definition: the data it reads, the
// tables it must write and their rules, where it runs, and its failures.
func runFacts(r *Run) (string, error) {
	var b strings.Builder
	b.WriteString(wrap("   ", "Reads "+dataFacts(r.Data)))
	for _, o := range r.AllOutputs() {
		ans, err := findAnswer(o.Answer)
		if err != nil {
			return "", err
		}
		b.WriteString("   Writes " + o.Table)
		if len(ans.values) > 0 { // without values, the table is a copy: every column
			fmt.Fprintf(&b, " (%s)", strings.Join(slices.Concat(ans.keys, ans.values), ", "))
		}
		b.WriteString("\n" + wrap("      ", ans.rule))
	}
	where := "on the shared Spark Connect server"
	if r.Kind == "sparkapp" {
		where = "as its own SparkApplication, in namespace " + r.namespace()
	}
	fmt.Fprintf(&b, "   Runs %s, for at most %g minutes\n", where, r.timeLimit().Minutes())
	for _, c := range r.Chaos {
		fmt.Fprintf(&b, "   💀 At studio.phase(%q), quest %s. Keep that call where it is.\n", c.On, chaosFacts[c.Action])
	}
	return b.String(), nil
}

var chaosFacts = map[string]string{
	"kill_server":    "kills the Spark Connect server",
	"kill_executors": "kills every executor pod",
}

func dataFacts(d gen.Spec) string {
	rows := math.Round(float64(d.Days*d.EventsPerDay) * (1 + d.DuplicateRatio))
	f := fmt.Sprintf("%s: about %s rows (%d days × %s events), %s players",
		gen.EventsTable, thousands(int64(rows)), d.Days, thousands(int64(d.EventsPerDay)), thousands(int64(d.Players)))
	for _, r := range []struct {
		ratio float64
		what  string
	}{
		{d.DuplicateRatio, "of events delivered twice"},
		{d.FailedPaymentRatio, "of payments failed (no amount)"},
		{d.HotKeyRatio, "of events by one player"},
	} {
		if r.ratio > 0 {
			f += fmt.Sprintf(", %s%% %s", strconv.FormatFloat(r.ratio*100, 'f', -1, 64), r.what)
		}
	}
	return f
}

func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// wrap breaks text into lines of about 95 characters, the width of the goals
// in level.yaml. The first line starts with indent; the others line up.
func wrap(indent, text string) string {
	const width = 95
	pad := strings.Repeat(" ", len([]rune(indent)))
	var b strings.Builder
	line := indent
	empty := true
	for _, w := range strings.Fields(text) {
		if !empty && len([]rune(line))+1+len([]rune(w)) > width {
			b.WriteString(line + "\n")
			line, empty = pad, true
		}
		if !empty {
			line += " "
		}
		line += w
		empty = false
	}
	return b.String() + line + "\n"
}

var notSlug = regexp.MustCompile(`[^\w\s-]`)
var slugSpace = regexp.MustCompile(`[-\s]+`)

// guideURL is the published page of a guide, at a heading if one is given
// (with the anchor MkDocs makes from it).
func guideURL(guide, heading string) string {
	u := guideSite + strings.TrimSuffix(strings.TrimPrefix(guide, "docs/"), ".md") + "/"
	if heading == "" {
		return u
	}
	slug := strings.ToLower(strings.TrimSpace(notSlug.ReplaceAllString(heading, "")))
	return u + "#" + slugSpace.ReplaceAllString(slug, "-")
}

type noteHeading struct {
	line   int
	prompt string // the section's ">" lines
}

// noteHeadings returns where each section of NOTES.md starts and what it asks.
func noteHeadings(path string) (map[string]noteHeading, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]noteHeading{}
	cur := ""
	for i, line := range strings.Split(string(b), "\n") {
		t := strings.TrimSpace(line)
		if h, ok := strings.CutPrefix(t, "## "); ok {
			cur = strings.TrimSpace(h)
			out[cur] = noteHeading{line: i + 1}
		} else if p, ok := strings.CutPrefix(t, ">"); ok && cur != "" {
			n := out[cur]
			n.prompt = strings.TrimSpace(n.prompt + "\n" + strings.TrimSpace(p))
			out[cur] = n
		}
	}
	return out, nil
}
