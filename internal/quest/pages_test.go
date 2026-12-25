// Adapted from Kafka Quest's internal/quest/pages_test.go, so that both
// courses' quest pages have the same layout.
package quest

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

// What a learner may be asked to take in at once. Do not raise these to make
// a quest fit: shorten what it shows.
const (
	maxBriefLines = 41 // the raid's three tables; every other quest is under 36
	maxBriefWidth = 100
)

// pageSections is the one order every quest page has.
var pageSections = []string{"## You pass when", "## Do this", "## Details", "## Stuck?"}

var update = flag.Bool("update", false, "write docs/quests from the levels and guides")

// eachQuest runs f for every quest of every level.
func eachQuest(t *testing.T, f func(t *testing.T, root string, l *Level, q *Quest)) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range levels {
		for i := range l.Quests {
			q := &l.Quests[i]
			t.Run(q.ID, func(t *testing.T) { f(t, root, l, q) })
		}
	}
}

// inOrder reports the first of parts that s lacks after the one before it.
func inOrder(s string, parts ...string) error {
	for _, p := range parts {
		_, rest, ok := strings.Cut(s, p)
		if !ok {
			return fmt.Errorf("lacks %q, or has it too early", p)
		}
		s = rest
	}
	return nil
}

// leaks returns the hint or review of q that s gives away, if any.
func leaks(q *Quest, s string) string {
	flat := strings.Join(strings.Fields(s), " ")
	for _, h := range append([]string{q.Review}, q.Hints...) {
		h = strings.Join(strings.Fields(h), " ")
		if h != "" && strings.Contains(flat, h[:min(len(h), 60)]) {
			return h
		}
	}
	return ""
}

// TestQuestPages checks that every quest has a web page, and that every page
// has the same parts in the same order.
func TestQuestPages(t *testing.T) {
	numbered := regexp.MustCompile(`(?m)^(\d+)\. (.+)$`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		file := filepath.Join(root, "docs", "quests", q.ID+".md")
		want, err := renderPage(root, l, q)
		if err != nil {
			t.Fatal(err)
		}
		if *update {
			if err := os.WriteFile(file, []byte(want), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		page := string(b)
		if page != want {
			t.Error("the page is out of date: go test ./internal/quest -run TestQuestPages -update")
		}
		title := fmt.Sprintf("# %s %s · %s\n", Icons[q.Type], q.ID, q.Title)
		if err := inOrder(page, append([]string{title}, pageSections...)...); err != nil {
			t.Fatal(err)
		}
		section := func(i int) string {
			_, s, _ := strings.Cut(page, pageSections[i]+"\n")
			if i+1 < len(pageSections) {
				s, _, _ = strings.Cut(s, pageSections[i+1]+"\n")
			}
			return s
		}
		pass := section(0)
		for _, s := range q.SLOs {
			row := regexp.MustCompile("(?m)^\\| (.+?) \\| `" + s.SLI + " ").FindStringSubmatch(pass)
			if row == nil {
				t.Errorf("the pass table lacks %s", s.SLI)
			} else if strings.Contains(row[1], "_") || len(strings.Fields(row[1])) < 3 {
				t.Errorf("%s is not said in plain words: %q", s.SLI, row[1])
			}
		}
		for _, h := range q.Answer {
			if !strings.Contains(pass, h) {
				t.Errorf("the pass section does not say that %q must be written", h)
			}
		}
		if q.Run != nil {
			for _, o := range q.Run.AllOutputs() {
				if !strings.Contains(pass, "`"+o.Table+"`") {
					t.Errorf("the pass section does not say what belongs in %s", o.Table)
				}
			}
		}
		steps := numbered.FindAllStringSubmatch(section(1), -1)
		if len(steps) < 2 || steps[0][1] != "1" {
			t.Errorf("Do this needs numbered steps, has %d", len(steps))
		}
		if !strings.Contains(section(1), "quest check "+q.ID) {
			t.Error("the steps do not say how to check")
		}
		if h := leaks(q, page); h != "" {
			t.Errorf("gives away a hint or the review: %q", h)
		}
		if q.Type == "quiz" && strings.Contains(page, "../figures/") {
			t.Error("shows a picture next to the questions: a quiz is answered from memory")
		}
	})
}

// TestPicturesAreRead checks that every picture is in a section that some
// quest sends its reader to.
func TestPicturesAreRead(t *testing.T) {
	read := map[string]bool{}
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		for _, h := range q.Read {
			read[l.Guide+h] = true
		}
	})
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		b, err := os.ReadFile(filepath.Join(root, l.Guide))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range guideHeading.FindAllStringSubmatch(string(b), -1) {
			if n := len(guideFigures(string(b), m[1])); n > 0 && !read[l.Guide+m[1]] && !strings.Contains(guideSection(string(b), m[1]), "\n### ") {
				t.Errorf("%s: no quest reads %q, which has a picture", l.Guide, m[1])
			}
		}
	})
}

// TestNoLeftoverPages checks that every page in docs/quests is a quest's. It
// asks the levels, not the subtests above, which may run for some quests only.
func TestNoLeftoverPages(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	levels, err := LoadLevels(root)
	if err != nil {
		t.Fatal(err)
	}
	quests := map[string]bool{}
	for _, l := range levels {
		for _, q := range l.Quests {
			quests[q.ID+".md"] = true
		}
	}
	pages, err := os.ReadDir(filepath.Join(root, "docs", "quests"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pages {
		if !quests[p.Name()] {
			t.Errorf("docs/quests/%s belongs to no quest: delete it", p.Name())
		}
	}
}

// TestQuestShowFits checks that quest show has the page's order and stays
// short enough to read without scrolling back.
func TestQuestShowFits(t *testing.T) {
	// A line that is only an address cannot be wrapped.
	address := regexp.MustCompile(`^\S*(https://|levels/)\S+$|^\d\. (Predict|Write|Answer|Tell).* levels/\S+$`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		got, err := Brief(root, l, q, &QuestRecord{}, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := inOrder(got, q.ID+" · "+q.Title, "You pass when", "Do this", "quest check "+q.ID); err != nil {
			t.Error(err)
		}
		if n, want := len(regexp.MustCompile(`(?m)^   \d+\. `).FindAllString(got, -1)), q.stages(); n != len(want) {
			t.Errorf("prints %d steps, want %d: %q", n, len(want), want)
		}
		lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
		if len(lines) > maxBriefLines {
			t.Errorf("%d lines, want at most %d", len(lines), maxBriefLines)
		}
		for _, line := range lines {
			if n := utf8.RuneCountInString(line); n > maxBriefWidth && !address.MatchString(strings.TrimSpace(line)) {
				t.Errorf("%d characters wide, want at most %d: %s", n, maxBriefWidth, line)
			}
		}
		if h := leaks(q, got); h != "" {
			t.Errorf("gives away a hint or the review: %q", h)
		}
	})
}

// TestPlainSLOs checks that the plain sentence of every SLO says what its
// operator and target do: "at least" for a floor, a limit for a ceiling, and
// "no" or "every" only where nothing else is allowed.
func TestPlainSLOs(t *testing.T) {
	floor := regexp.MustCompile(`(?i)\bat least \{`)
	eachQuest(t, func(t *testing.T, root string, l *Level, q *Quest) {
		for _, s := range q.SLOs {
			text, ok := plainSLOs[s.SLI]
			absolute := (s.Op == "<=" && s.Target == 0) || (s.Op == ">=" && s.Target == 1)
			switch {
			case !ok:
				t.Errorf("%s has no sentence in plainSLOs", s.SLI)
			case !strings.Contains(text, "{") && !absolute:
				t.Errorf("%q hides the target of %s", text, s)
			case strings.Contains(text, "{") && floor.MatchString(text) != (s.Op == ">="):
				t.Errorf("%q does not fit %s", text, s)
			}
		}
	})
}

// renderPage writes a quest's web page: the same facts as quest show, plus
// the guide's pictures and commands for it. Everything comes from level.yaml,
// the starter, the referee's answers, and the guide, so a page is never edited
// by hand.
func renderPage(root string, l *Level, q *Quest) (string, error) {
	b, err := os.ReadFile(filepath.Join(root, l.Guide))
	if err != nil {
		return "", err
	}
	guide := string(b)
	todos, err := l.Todos(root)
	if err != nil {
		return "", err
	}
	notes, err := noteHeadings(l.NotesPath())
	if err != nil {
		return "", err
	}
	guideFile := "../levels/" + filepath.Base(l.Guide)
	link := func(heading string) string {
		_, anchor, _ := strings.Cut(guideURL(l.Guide, heading), "#")
		return fmt.Sprintf("[%s](%s#%s)", heading, guideFile, anchor)
	}
	var links []string
	figures := false
	for _, h := range q.Read {
		links = append(links, link(h))
		// A quiz is answered from memory: no pictures beside its questions.
		figures = figures || q.Type != "quiz" && len(guideFigures(guide, h)) > 0
	}
	own := guideSection(guide, fmt.Sprintf("%s %s %s", Icons[q.Type], q.ID, q.Title))

	var p strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&p, format, a...) }
	w("# %s %s · %s\n\n", Icons[q.Type], q.ID, q.Title)
	w("%s%s · %d points · [%s %s](%s)\n\n", strings.ToUpper(q.Type[:1]), q.Type[1:], q.Points, l.ID, l.Title, guideFile)
	first, rest := firstSentence(markdown(q.Goal))
	w("**%s**%s\n", first, rest)

	w("\n%s\n", pageSections[0])
	if len(q.SLOs) > 0 {
		w("\n| Target | Measured as |\n|---|---|\n")
		for _, s := range q.SLOs {
			w("| %s | `%s` |\n", s.Plain(), strings.TrimSpace(s.String()))
		}
	}
	if q.Run != nil {
		w("\nThe program must also end without an error, within %g minutes.\n", q.Run.timeLimit().Minutes())
	}
	if len(q.Answer) > 0 {
		w("\n%s.\n", answersNeeded(q))
	}
	if q.Run != nil {
		w("\n%s:\n\n", tablesTitle(q.Run))
		for _, o := range q.Run.AllOutputs() {
			t, err := outputFacts(o)
			if err != nil {
				return "", err
			}
			w("- `%s`", t.table)
			if len(t.columns) > 0 {
				w(" (`%s`)", strings.Join(t.columns, "`, `"))
			}
			w(". %s\n", markdown(t.rule))
		}
	}

	w("\n%s\n\n", pageSections[1])
	step := 0
	next := func(format string, a ...any) {
		step++
		w("%d. %s\n", step, fmt.Sprintf(format, a...))
	}
	inNotes := func(do stage, headings []string) {
		next("**%s** in `%s`:\n", do, rel(root, l.NotesPath()))
		for _, h := range headings {
			questions := questionStart.Split(notes[h].prompt, -1)
			if len(questions) == 1 {
				w("    - *%s*, line %d: %s\n", h, notes[h].line, markdown(notes[h].prompt))
				continue
			}
			w("    - *%s*, line %d:\n\n", h, notes[h].line)
			for i, s := range questions[1:] {
				w("        %d. %s\n", i+1, markdown(s))
			}
		}
		w("\n")
	}
	check := func(do stage, note string) {
		next("**%s**%s\n\n    ```bash\n    quest check %s\n    ```\n", do, note, q.ID)
	}
	watched := false
	for _, a := range q.stages() {
		switch a {
		case doRead:
			switch {
			case figures:
				next("**Read** %s. The pictures are [below](#pictures) too.\n", strings.Join(links, ", "))
			default:
				next("**Read** %s.\n", strings.Join(links, ", "))
			}
		case doPredict:
			inNotes(a, q.Predict)
		case doAnswer, doWrite, doTell:
			inNotes(a, q.Answer)
		case doReview:
			next("**%s**: %s.\n", a, strings.Join(links, ", "))
		case doSteps:
			next("**Change your code**, one step at a time. `quest check` says which steps are done.\n")
			for _, s := range q.Steps {
				w("    - **%s.** %s (`%s`)", s.ID, markdown(s.Title), strings.Join(s.SLOs, "`, `"))
				for _, at := range places(todos, q.ID+s.ID) {
					w("<br>%s", pagePlace(at))
				}
				w("\n")
			}
			w("\n")
		case doChange:
			next("**Change your code**. The lines are the `TODO`s.\n")
			for _, at := range l.files(root, q, todos) {
				w("    - %s\n", pagePlace(at))
			}
			w("\n")
		case doCommands:
			next("**Run the command** [below](#commands-and-where-to-look) and compare with your prediction.\n")
			watched = true
		case doTry, doCheck, doAgain:
			note := "."
			switch {
			case a == doTry:
				note = ", and compare it with your prediction."
			case a == doAgain:
				note = ", now that your notes are written."
			case q.Type == "quiz":
				note = ". When you pass, it prints our answers: compare them with yours."
			}
			if own != "" && !watched {
				note += " What to look at meanwhile is [below](#commands-and-where-to-look)."
				watched = true
			}
			check(a, note)
		default:
			return "", fmt.Errorf("the page does not know the step %q", a)
		}
	}

	w("\n%s\n", pageSections[2])
	if own != "" {
		own = strings.NewReplacer("](#", "]("+guideFile+"#", "](L", "](../levels/L").Replace(own)
		w("\n### Commands and where to look\n\n%s\n", own)
	}
	if figures {
		w("\n### Pictures\n")
		for _, h := range q.Read {
			for i, f := range guideFigures(guide, h) {
				if i == 0 {
					w("\nFrom %s:\n", link(h))
				}
				w("\n%s\n", f)
			}
		}
	}
	if q.Run != nil {
		w("\n### The run\n\n")
		for _, f := range runFacts(q.Run) {
			w("- %s.\n", markdown(f))
		}
	}
	if len(q.SLOs) > 0 {
		w("\n### Why these targets\n\n")
		for _, s := range q.SLOs {
			w("- `%s`: %s\n", s.SLI, markdown(s.Why))
		}
		// Markdown needs an empty line before a list.
		w("\nWhat Partition Studio promised (the SLA):\n\n%s\n", strings.Replace(strings.TrimSpace(l.SLA), "\n- ", "\n\n- ", 1))
	}
	switch q.Type {
	case "quiz":
		w("\nThe questions are the kind an interviewer asks. Writing the answer yourself, before you look, is the exercise.\n")
	case "story":
		w("\nInterviewers ask for a story like this one. The numbers are in `record/history.jsonl`: one line per check you ran, with everything it measured.\n")
	}

	w("\n%s\n\n", pageSections[3])
	switch n := len(q.Hints); {
	case n == 1:
		w("- `quest hint %s` shows the one hint. It costs 5 points when you pass.\n", q.ID)
	case n > 1:
		w("- `quest hint %s` shows the next of %d hints. Each costs 5 points when you pass.\n", q.ID, n)
	case q.Type == "tutorial":
		w("- This quest has no hints. The ideas behind it are in [the guide of %s](%s).\n", l.ID, guideFile)
	}
	if q.Run != nil {
		w("- A check that does not pass says which target it missed.\n")
		w("- `quest doctor` says whether the lab is healthy.\n")
	}
	w("- `quest show %s` prints this page's short version in the terminal. New to SLOs? [How grading works](../slo.md)\n", q.ID)
	// At the end: MkDocs takes a page's menu title only from a first line.
	w("\n<!-- Made from %s and %s. Do not edit; run: go test ./internal/quest -run TestQuestPages -update -->\n",
		rel(root, filepath.Join(l.dir, "level.yaml")), l.Guide)
	return p.String(), nil
}

// markdown puts a plain text on one line and escapes what a page would take
// for HTML or emphasis, except in code spans.
func markdown(s string) string {
	parts := strings.Split(strings.Join(strings.Fields(s), " "), "`")
	for i := 0; i < len(parts); i += 2 {
		parts[i] = strings.NewReplacer("<", "&lt;", "*", `\*`).Replace(parts[i])
	}
	return strings.Join(parts, "`")
}

// pagePlace formats a place in the starter: `file`, line 76.
func pagePlace(at string) string {
	file, line, ok := strings.Cut(at, ":")
	switch {
	case !ok:
		return "`" + file + "`"
	case strings.Contains(line, ","):
		return "`" + file + "`, lines " + line
	}
	return "`" + file + "`, line " + line
}

// questionStart is where a numbered question of a quiz starts in its prompt.
var questionStart = regexp.MustCompile(`(?m)^\d+\. `)

// firstSentence splits a goal after its first sentence. The next one may start
// with a file name, in lower case.
func firstSentence(s string) (first, rest string) {
	for i := 0; i+2 < len(s); i++ {
		if strings.IndexByte(".?!", s[i]) >= 0 && s[i+1] == ' ' {
			return s[:i+1], s[i+1:]
		}
	}
	return s, ""
}

// guideSection returns the text below a heading of a guide, up to the next
// heading of the same or a higher level.
func guideSection(guide, heading string) string {
	if heading == "" {
		return ""
	}
	var out []string
	level, code := 0, false
	for _, line := range strings.Split(guide, "\n") {
		if strings.HasPrefix(line, "```") {
			code = !code
		}
		marks := len(line) - len(strings.TrimLeft(line, "#"))
		isHeading := !code && marks > 0 && strings.HasPrefix(line[marks:], " ")
		switch {
		case isHeading && level == 0 && line[marks+1:] == heading:
			level = marks
		case isHeading && level > 0 && marks <= level:
			return strings.TrimSpace(strings.Join(out, "\n"))
		case level > 0:
			out = append(out, line)
		}
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// guideFigure is a picture in a guide and the numbered list that explains it.
var guideFigure = regexp.MustCompile(`(?m)^!\[[^\]]+\]\(\.\./figures/[\w-]+\.svg\)\n\n(?:\d+\. .+\n)+`)

// guideFigures returns the pictures of the guide's section under heading, each
// with its list.
func guideFigures(guide, heading string) []string {
	figures := guideFigure.FindAllString(guideSection(guide, heading)+"\n", -1)
	for i := range figures {
		figures[i] = strings.TrimSpace(figures[i])
	}
	return figures
}
