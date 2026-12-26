// Package quest loads level definitions, runs quests against the lab, and
// keeps the learner's progress.
package quest

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"spark101/internal/gen"
)

type Level struct {
	ID    string `yaml:"id"`
	Title string `yaml:"title"`
	Act   int    `yaml:"act"`
	Book  string `yaml:"book"`
	Guide string `yaml:"guide"`
	Notes string `yaml:"notes"`
	// SLA is the promise Partition Studio makes to another team in the story.
	// Quest SLOs are the internal targets that keep that promise.
	SLA    string  `yaml:"sla"`
	Quests []Quest `yaml:"quests"`

	dir string
}

type Quest struct {
	ID     string `yaml:"id"`
	Type   string `yaml:"type"` // tutorial | mission | boss | quiz | exploration | story
	Title  string `yaml:"title"`
	Goal   string `yaml:"goal"`
	Points int    `yaml:"points"`
	// Read lists the guide's headings to read before this quest, without the
	// leading #s.
	Read []string `yaml:"read"`
	// Steps split a mission into parts a learner can finish one at a time.
	Steps []Step `yaml:"steps"`
	// Predict lists NOTES.md sections that must be written before a run.
	Predict []string `yaml:"predict"`
	// Answer lists NOTES.md sections that must be written to pass.
	Answer []string `yaml:"answer"`
	Run    *Run     `yaml:"run"`
	SLOs   []SLO    `yaml:"slos"`
	// Hints and Review are spoilers. They live in spoilers/<level>.yaml, away
	// from the files a learner opens to work on the level.
	Hints  []string `yaml:"-"`
	Review string   `yaml:"-"`
}

// Step is one part of a quest. Its code is marked TODO(<quest ID><step ID>),
// like TODO(L19-1b), and its SLOs (names of the quest's SLIs) tell the learner
// when it is done. SLOs no step names must hold in every step.
type Step struct {
	ID    string   `yaml:"id"`
	Title string   `yaml:"title"`
	SLOs  []string `yaml:"slos"`
}

// Run describes how to execute the learner's program.
//
// Kind "report" (the default): quest makes sure the lake holds the dataset
// Data describes, drops the output tables, and runs Program (a Python file
// in the level, a Spark Connect client) once, injecting Chaos at the phases
// the program marks. The referee compares each output with its ledger and
// measures the run in Spark's event log by the run's tag.
//
// Kind "sparkapp": the same, except that quest submits Manifest (the
// learner's SparkApplication) to Namespace with Program as its main file,
// and the operator runs it as a batch application (Act 5).
type Run struct {
	Kind    string   `yaml:"kind"`
	Program string   `yaml:"program"`
	Data    gen.Spec `yaml:"data"`
	// Output is the table the program writes, like "finance.daily_revenue",
	// and Answer the ledger it must match (see answers.go). Outputs lists
	// several, for programs that write more than one table.
	Output  string   `yaml:"output"`
	Answer  string   `yaml:"answer"`
	Outputs []Output `yaml:"outputs"`
	Chaos   []Chaos  `yaml:"chaos"`
	Timeout Duration `yaml:"timeout"`
	// Manifest is the SparkApplication of kind "sparkapp" runs, a file in
	// the level's directory, and Namespace where quest submits it.
	Manifest  string `yaml:"manifest"`
	Namespace string `yaml:"namespace"`
}

type Output struct {
	Table  string `yaml:"table"`
	Answer string `yaml:"answer"`
}

// AllOutputs is Outputs, or the single Output and Answer.
func (r *Run) AllOutputs() []Output {
	if len(r.Outputs) > 0 {
		return r.Outputs
	}
	return []Output{{Table: r.Output, Answer: r.Answer}}
}

// namespace is Namespace, or finance's team namespace.
func (r *Run) namespace() string {
	if r.Namespace != "" {
		return r.Namespace
	}
	return TeamNamespace
}

// timeLimit is Timeout, or the default.
func (r *Run) timeLimit() time.Duration {
	if r.Timeout.Duration > 0 {
		return r.Timeout.Duration
	}
	return 5 * time.Minute
}

// SLO is one objective on one SLI measured by the referee.
type SLO struct {
	SLI    string  `yaml:"sli"`
	Op     string  `yaml:"op"` // "<=" or ">="
	Target float64 `yaml:"target"`
	Unit   string  `yaml:"unit"`
	Why    string  `yaml:"why"`
}

// completedSLO is graded in every run, on top of the quest's own SLOs.
var completedSLO = SLO{SLI: "completed", Op: ">=", Target: 1, Why: "Your program must exit without an error, within the time limit."}

// grades reports whether one of q's SLOs is about sli.
func (q *Quest) grades(sli string) bool {
	return slices.ContainsFunc(q.SLOs, func(s SLO) bool { return s.SLI == sli })
}

func (s SLO) Met(v float64) bool {
	if s.Op == ">=" {
		return v >= s.Target
	}
	return v <= s.Target
}

type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	d.Duration = v
	return err
}

// LoadLevels reads every levels/*/level.yaml under root, with its hints and
// reviews from spoilers/, ordered by level number (L2 before L10).
func LoadLevels(root string) ([]*Level, error) {
	paths, err := filepath.Glob(filepath.Join(root, "levels", "*", "level.yaml"))
	if err != nil {
		return nil, err
	}
	var levels []*Level
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var l Level
		dec := yaml.NewDecoder(strings.NewReader(string(b)))
		dec.KnownFields(true)
		if err := dec.Decode(&l); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		l.dir = filepath.Dir(p)
		if err := l.loadSpoilers(filepath.Join(root, "spoilers", filepath.Base(l.dir)+".yaml")); err != nil {
			return nil, err
		}
		levels = append(levels, &l)
	}
	slices.SortFunc(levels, func(a, b *Level) int { return levelNumber(a.ID) - levelNumber(b.ID) })
	return levels, nil
}

// loadSpoilers reads the hints and the review of each of the level's quests,
// keyed by quest ID.
func (l *Level) loadSpoilers(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	spoilers := map[string]struct {
		Hints  []string `yaml:"hints"`
		Review string   `yaml:"review"`
	}{}
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&spoilers); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for i := range l.Quests {
		q := &l.Quests[i]
		q.Hints, q.Review = spoilers[q.ID].Hints, spoilers[q.ID].Review
		delete(spoilers, q.ID)
	}
	for id := range spoilers {
		return fmt.Errorf("%s: %s has no quest %q", path, l.ID, id)
	}
	return nil
}

func levelNumber(id string) int {
	n, _ := strconv.Atoi(strings.TrimPrefix(strings.ToUpper(id), "L"))
	return n
}

// Find returns the quest with the given ID and its level.
func Find(levels []*Level, id string) (*Level, *Quest, error) {
	for _, l := range levels {
		for i := range l.Quests {
			if strings.EqualFold(l.Quests[i].ID, id) {
				return l, &l.Quests[i], nil
			}
		}
	}
	return nil, nil, fmt.Errorf("no quest %q (see `quest status`)", id)
}

func (l *Level) NotesPath() string { return filepath.Join(l.dir, l.Notes) }

func (l *Level) Dir() string { return l.dir }
