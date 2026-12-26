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
	"unicode/utf8"

	"spark101/internal/gen"
)

// A brief is what `quest show` prints: what counts as passing and what to do,
// on one screen. It is the short version of the quest's web page
// (docs/quests, made by pages_test.go), in the same order. What can be read
// from the level files and the referee (the data, the tables and their rules,
// the failures, the SLOs, where the TODOs are) is, so neither can drift from
// what `quest check` plays and grades.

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

// Brief renders a quest for `quest show`. full adds the sections to read, the
// notes' questions, the level's SLA, and why each SLO has its target.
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
	line := func(first, rest, text string) { b.WriteString(wrap(first, rest, text) + "\n") }
	fmt.Fprintf(&b, "%s %s · %s (%s, %d pts)\n\n", Icons[q.Type], q.ID, q.Title, q.Type, q.Points)
	line("", "", q.Goal)

	b.WriteString("\n🎯 You pass when\n")
	for _, s := range q.SLOs {
		line("   ", "   ", fmt.Sprintf("%s (%s)", s.Plain(), s))
		if full {
			line("     why: ", "     ", s.Why)
		}
	}
	if len(q.Answer) > 0 {
		fmt.Fprintf(&b, "   %s\n", answersNeeded(q))
	}
	if q.Run != nil {
		b.WriteString("\n📋 " + tablesTitle(q.Run) + "\n")
		for _, o := range q.Run.AllOutputs() {
			t, err := outputFacts(o)
			if err != nil {
				return "", fmt.Errorf("%s: %w", q.ID, err)
			}
			line("   ", "      ", t.heading()+": "+t.rule)
		}
	}

	b.WriteString("\n👉 Do this\n")
	step := 0
	next := func(format string, a ...any) {
		step++
		fmt.Fprintf(&b, "   %d. %s\n", step, fmt.Sprintf(format, a...))
	}
	// inNotes is a step that writes sections of NOTES.md.
	inNotes := func(do stage, headings []string) {
		for _, h := range headings {
			mark := "⬜"
			if written[h] != "" {
				mark = "✅"
			}
			next("%s: %s %s  %s:%d", do, mark, h, rel(root, l.NotesPath()), notes[h].line)
			if full && written[h] == "" {
				line("         ", "         ", notes[h].prompt)
			}
		}
	}
	for _, a := range q.stages() {
		switch a {
		case doRead, doReview:
			next("%s: %s", a, pageURL(q.ID))
			if full {
				for _, h := range q.Read {
					fmt.Fprintf(&b, "      %s\n         %s\n", h, guideURL(l.Guide, h))
				}
			}
		case doPredict:
			inNotes(a, q.Predict)
		case doAnswer, doWrite, doTell:
			inNotes(a, q.Answer)
		case doSteps:
			next("%s", a)
			for _, s := range q.Steps {
				line("      "+s.ID+". ", "         ", fmt.Sprintf("%s (%s)", s.Title, strings.Join(s.SLOs, ", ")))
				for _, at := range places(todos, q.ID+s.ID) {
					fmt.Fprintf(&b, "         %s\n", at)
				}
			}
		case doChange:
			next("%s", a)
			for _, at := range l.files(root, q, todos) {
				fmt.Fprintf(&b, "      %s\n", at)
			}
		case doCommands:
			next("%s", a)
		case doTry, doCheck, doAgain:
			next("%s: quest check %s", a, q.ID)
		}
	}

	if q.Run != nil {
		b.WriteString("\n🎮 The run\n")
		for _, f := range runFacts(q.Run) {
			line("   ", "      ", f)
		}
	}
	if full && l.SLA != "" {
		fmt.Fprintf(&b, "\n📜 SLA (the promise this level must keep)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(l.SLA), "\n", "\n   "))
	}
	if rec.HintsUsed > 0 {
		b.WriteString("\n💡 Hints revealed so far\n")
		for i := 0; i < rec.HintsUsed && i < len(q.Hints); i++ {
			fmt.Fprintf(&b, "   %d. %s\n", i+1, strings.ReplaceAll(strings.TrimSpace(q.Hints[i]), "\n", "\n      "))
		}
	}
	if rec.Passed && q.Review != "" {
		fmt.Fprintf(&b, "\n🔍 Review (you passed)\n   %s\n", strings.ReplaceAll(strings.TrimSpace(q.Review), "\n", "\n   "))
	}
	var more []string
	if len(q.Hints) > rec.HintsUsed {
		more = append(more, "Stuck? quest hint "+q.ID)
	}
	if !full && len(q.SLOs) > 0 {
		more = append(more, "Why these targets? quest show "+q.ID+" --full")
	}
	if len(more) > 0 {
		fmt.Fprintf(&b, "\n💡 %s\n", strings.Join(more, " · "))
	}
	return b.String(), nil
}

// stage is a step under "Do this". Its text is what quest show prints.
type stage string

const (
	doRead     stage = "Read"
	doPredict  stage = "Predict"
	doTry      stage = "See what it does now"
	doSteps    stage = "Change your code, one step at a time"
	doChange   stage = "Change your code (:lines are the TODOs)"
	doCommands stage = "Run the page's commands, and compare with your prediction"
	doCheck    stage = "Check"
	doWrite    stage = "Write what you saw"
	doAgain    stage = "Check again"
	doAnswer   stage = "Answer from memory"
	doReview   stage = "Read up on what you were unsure about"
	doTell     stage = "Tell it"
)

// stages returns what to do in a quest, in order. quest show and the quest's
// page both print this list, each in its own form.
func (q *Quest) stages() []stage {
	switch q.Type {
	case "quiz":
		return []stage{doAnswer, doReview, doCheck}
	case "story":
		return []stage{doTell, doCheck}
	}
	out := []stage{doRead}
	if len(q.Predict) > 0 {
		out = append(out, doPredict)
	}
	if q.Run == nil {
		return append(out, doCommands, doWrite, doCheck)
	}
	// Running the old code first shows whether the prediction was right, and
	// gives the numbers to compare with. A tutorial has nothing to compare,
	// and one that only submits a manifest has nothing to change either.
	if q.Type != "tutorial" {
		out = append(out, doTry)
	}
	switch {
	case len(q.Steps) > 0:
		out = append(out, doSteps)
	case q.Type != "tutorial" || q.Run.Manifest == "":
		out = append(out, doChange)
	}
	out = append(out, doCheck)
	if len(q.Answer) > 0 {
		// The notes ask what the run showed, so they come after it.
		out = append(out, doWrite, doAgain)
	}
	return out
}

// answersNeeded says which NOTES.md sections must be written to pass.
func answersNeeded(q *Quest) string {
	return "Your " + strings.Join(q.Answer, " and ") + " is written in NOTES.md, in your own words"
}

// plainSLOs says what an SLI's target means in plain words. {n} is the target
// and {size} a target in bytes.
var plainSLOs = map[string]string{
	"wrong_rows":          "Every table holds exactly the right rows",
	"jobs":                "The counting ran as Spark jobs on the server",
	"input_records":       "Spark reads at most {n} rows",
	"result_bytes":        "At most {size} go to the driver as results",
	"shuffle_write_bytes": "At most {size} are shuffled",
	"exchanges":           "The data is shuffled at most {n} times",
	"max_plan_operators":  "No plan has more than {n} operators",
	"python_udfs":         "No row goes through a Python function",
	"output_files":        "The output has at most {n} data files",
	"output_snapshots":    "At most {n} snapshot of the table is left",
	"tasks":               "The job runs at most {n} tasks",
	"partition_cap":       "Every step could use at least {n} tasks if the data grew",
	"sort_merge_joins":    "No join has to sort and shuffle both sides",
	"broadcast_joins":     "Nothing is broadcast",
	"skew_ratio":          "No task reads more than {n} times as much as the median task",
	"jobs_unfinished":     "Nothing you started is still running at the end",
	"cached_left":         "Nothing you cached is still on the server at the end",
	"report_waited_tasks": "At most {n} other tasks start while the report waits",
	"executors_released":  "At least {n} executor goes back while the job waits",
}

// Plain says in plain words what the SLO asks for.
func (s SLO) Plain() string {
	return strings.NewReplacer(
		"{n}", thousands(int64(s.Target)),
		"{size}", format(s.Target, "bytes"),
	).Replace(plainSLOs[s.SLI])
}

// pageURL is the published web page of a quest.
func pageURL(id string) string { return guideSite + "quests/" + id + "/" }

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
				b.WriteString(wrap("   ", "   ", s.SLI+": "+s.Why) + "\n")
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

// output is a table a run must write, as the referee checks it.
type output struct {
	table   string
	columns []string // empty if the table is a copy: every column
	rule    string
}

func outputFacts(o Output) (output, error) {
	ans, err := findAnswer(o.Answer)
	if err != nil {
		return output{}, err
	}
	out := output{table: o.Table, rule: ans.rule}
	if len(ans.values) > 0 {
		out.columns = slices.Concat(ans.keys, ans.values)
	}
	return out, nil
}

// heading is the table with its columns: "finance.tier_revenue (tier, ...)".
func (o output) heading() string {
	if len(o.columns) == 0 {
		return o.table
	}
	return fmt.Sprintf("%s (%s)", o.table, strings.Join(o.columns, ", "))
}

// tablesTitle heads the tables a run must write.
func tablesTitle(r *Run) string {
	if len(r.AllOutputs()) == 1 {
		return "The table to write"
	}
	return "The tables to write"
}

// runFacts describes a run from its definition: the data it reads, where it
// runs, and its failures.
func runFacts(r *Run) []string {
	where := "on the shared Spark Connect server"
	if r.Kind == "sparkapp" {
		where = "as its own SparkApplication, in namespace " + r.namespace()
	}
	facts := []string{
		"Reads " + dataFacts(r.Data),
		fmt.Sprintf("Runs %s, for at most %g minutes", where, r.timeLimit().Minutes()),
	}
	for _, c := range r.Chaos {
		facts = append(facts, fmt.Sprintf("💀 At studio.phase(%q), quest %s. Keep the call there", c.On, chaosFacts[c.Action]))
	}
	return facts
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
		{d.BundleRatio, "of purchases are bundles (numeric item_id)"},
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

// wrap breaks text into lines of at most 100 characters: the first starts with
// first, the others with rest.
func wrap(first, rest, text string) string {
	const width = 100
	line := first
	var b strings.Builder
	for i, w := range strings.Fields(text) {
		switch {
		case i == 0:
		case utf8.RuneCountInString(line)+1+utf8.RuneCountInString(w) > width:
			b.WriteString(line + "\n")
			line = rest
		default:
			line += " "
		}
		line += w
	}
	return b.String() + line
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
