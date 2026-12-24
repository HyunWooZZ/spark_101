// Package eventlog reads Spark event logs (JSON lines, one listener event per
// line) and measures what Spark did for one quest run: the jobs carrying the
// run's Spark Connect tag, their stages and tasks, and the physical plans of
// their SQL executions. These are the execution SLIs of docs/design.md.
package eventlog

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Run is everything one tagged run did.
type Run struct {
	Tag      string   // the tag the run's jobs carry
	Sessions []string // the run's Connect session IDs
	Jobs     []Job
	// ExecutorsReleased counts executors the application removed before
	// its last tagged job started (dynamic allocation giving them back),
	// in applications that ran tagged jobs.
	ExecutorsReleased int
	// live holds the applications whose jobs can still be running: of the
	// attempts of one application (by name), the one that started last. A
	// killed Connect server's jobs never get an end event.
	live   map[int]bool
	latest map[string]app // by application name
	// Stages by "app/id.attempt"; only stages of the run's jobs.
	Stages map[string]*Stage
	// Plans are the physical plans of the SQL executions the run's jobs
	// belong to, by "app/execution ID".
	Plans map[string]string
}

type Job struct {
	ID          int64
	App         int   // index of the application's log
	ExecutionID int64 // -1 when the job is not part of a SQL execution
	Submitted   int64 // submission time, ms since the epoch
	Completed   int64 // completion time, ms since the epoch (0 while running)
	Tags        string
	StageIDs    []int64
	Ended       bool
	Succeeded   bool
}

type Stage struct {
	ID, Attempt int64
	Name        string
	Tasks       []Task
}

type Task struct {
	Job              int   // index in Run.Jobs of the job that ran it
	Launched         int64 // ms since the epoch
	DurationMs       int64
	Failed           bool
	InputBytes       int64
	InputRecords     int64
	ShuffleReadBytes int64
	// ShuffleReadRecords is what skew is measured in: records are the same
	// on every machine, durations are not.
	ShuffleReadRecords int64
	ShuffleWriteBytes  int64
	MemorySpilled      int64
	DiskSpilled        int64
	ResultBytes        int64
}

// Read parses every event log under dir (rolling logs are directories of
// numbered files) and keeps what belongs to jobs whose tags include
// "_Tag_<tag>", the form Spark Connect gives a session's tags, or the tag
// itself, as a batch application's SparkContext.addJobTag sets it. Jobs of
// the given Connect sessions belong to the run too, whatever their thread:
// tags are per thread, sessions are not.
//
// Job, stage, and execution IDs start at 0 in every application (and in
// every attempt of the Connect server), so each log is parsed on its own.
func Read(dir, tag string, sessions ...string) (*Run, error) {
	apps, err := logFiles(dir)
	if err != nil {
		return nil, err
	}
	run := &Run{Tag: tag, Sessions: sessions, Stages: map[string]*Stage{}, Plans: map[string]string{}, latest: map[string]app{}}
	for i, files := range apps {
		p := parser{
			app:      i,
			tag:      tag,
			suffix:   "_Tag_" + tag,
			ops:      operationTags(sessions),
			run:      run,
			stages:   map[int64]bool{},
			plans:    map[int64]string{},
			jobs:     map[int64]int{},
			stageJob: map[int64]int{},
		}
		for _, f := range files {
			if err := p.file(f); err != nil {
				return nil, fmt.Errorf("%s: %w", f, err)
			}
		}
		p.finish()
		if cur, ok := run.latest[p.name]; !ok || p.start >= cur.start {
			run.latest[p.name] = app{i, p.start}
		}
	}
	run.live = map[int]bool{}
	for _, a := range run.latest {
		run.live[a.index] = true
	}
	return run, nil
}

// finish keeps the plans of the application's tagged jobs, and counts the
// executors it released while they still had work coming.
func (p *parser) finish() {
	if len(p.jobs) == 0 {
		return
	}
	if !p.sawTag {
		// A batch application of another run: none of it is ours.
		p.run.Jobs = p.run.Jobs[:p.first]
		prefix := fmt.Sprintf("%d/", p.app)
		for k := range p.run.Stages {
			if strings.HasPrefix(k, prefix) {
				delete(p.run.Stages, k)
			}
		}
		return
	}
	var last int64
	for _, j := range p.run.Jobs[p.first:] {
		if plan, ok := p.plans[j.ExecutionID]; ok {
			p.run.Plans[fmt.Sprintf("%d/%d", p.app, j.ExecutionID)] = plan
		}
		last = max(last, j.Submitted)
	}
	for _, t := range p.removed {
		if t < last {
			p.run.ExecutorsReleased++
		}
	}
}

// logFiles lists each application's event log files in the order Spark
// wrote them: rolling directories (eventlog_v2_<app>/events_<n>_<app>) by
// n, and single files.
func logFiles(dir string) ([][]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out [][]string
	for _, e := range entries {
		path := filepath.Join(dir, e.Name())
		if !e.IsDir() {
			if !strings.HasPrefix(e.Name(), ".") {
				out = append(out, []string{path})
			}
			continue
		}
		inner, err := os.ReadDir(path)
		if err != nil {
			return nil, err
		}
		var events []string
		for _, f := range inner {
			if strings.HasPrefix(f.Name(), "events_") {
				events = append(events, filepath.Join(path, f.Name()))
			}
		}
		sort.Slice(events, func(i, j int) bool { return seq(events[i]) < seq(events[j]) })
		if len(events) > 0 {
			out = append(out, events)
		}
	}
	return out, nil
}

// seq is n in events_<n>_<app>.
func seq(path string) int {
	parts := strings.SplitN(filepath.Base(path), "_", 3)
	if len(parts) < 2 {
		return 0
	}
	n, _ := strconv.Atoi(parts[1])
	return n
}

type parser struct {
	app      int // index of the application's log, for keys across logs
	first    int // index in run.Jobs of this application's first job
	removed  []int64
	stageJob map[int64]int // stage ID -> index in run.Jobs
	sawTag   bool          // the application ran a tagged job
	start    int64         // the application's start time
	name     string        // the application's name
	tag      string
	suffix   string
	ops      []string // "_Session_<id>_Operation_" of the run's sessions
	run      *Run
	stages   map[int64]bool   // stage IDs of the run's jobs
	plans    map[int64]string // every SQL execution's plan, by ID
	jobs     map[int64]int    // job ID -> index in run.Jobs
}

// event holds the fields of the listener events the referee uses (Spark's
// JsonProtocol names them with spaces).
type event struct {
	Event string `json:"Event"`

	// SparkListenerJobStart / JobEnd
	JobID      *int64            `json:"Job ID"`
	StageIDs   []int64           `json:"Stage IDs"`
	Properties map[string]string `json:"Properties"`
	JobResult  *struct {
		Result string `json:"Result"`
	} `json:"Job Result"`

	SubmissionTime int64  `json:"Submission Time"`
	CompletionTime int64  `json:"Completion Time"`
	AppName        string `json:"App Name"`
	Timestamp      int64  `json:"Timestamp"`

	// SparkListenerTaskEnd
	StageID      *int64 `json:"Stage ID"`
	StageAttempt int64  `json:"Stage Attempt ID"`
	TaskInfo     *struct {
		LaunchTime int64 `json:"Launch Time"`
		FinishTime int64 `json:"Finish Time"`
		Failed     bool  `json:"Failed"`
	} `json:"Task Info"`
	TaskMetrics *struct {
		ResultSize    int64 `json:"Result Size"`
		MemorySpilled int64 `json:"Memory Bytes Spilled"`
		DiskSpilled   int64 `json:"Disk Bytes Spilled"`
		ShuffleRead   struct {
			Remote  int64 `json:"Remote Bytes Read"`
			Local   int64 `json:"Local Bytes Read"`
			Records int64 `json:"Total Records Read"`
		} `json:"Shuffle Read Metrics"`
		ShuffleWrite struct {
			Bytes int64 `json:"Shuffle Bytes Written"`
		} `json:"Shuffle Write Metrics"`
		Input struct {
			Bytes   int64 `json:"Bytes Read"`
			Records int64 `json:"Records Read"`
		} `json:"Input Metrics"`
	} `json:"Task Metrics"`

	// SparkListenerStageSubmitted / Completed
	StageInfo *struct {
		ID      int64  `json:"Stage ID"`
		Attempt int64  `json:"Stage Attempt ID"`
		Name    string `json:"Stage Name"`
	} `json:"Stage Info"`

	// SparkListenerSQLExecutionStart and SparkListenerSQLAdaptiveExecutionUpdate
	ExecutionID  *int64 `json:"executionId"`
	PhysicalPlan string `json:"physicalPlanDescription"`
}

func (p *parser) file(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	// Plans and job properties make long lines.
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		line := sc.Bytes()
		// Skip the events the referee never needs before decoding them.
		if !relevant(line) {
			continue
		}
		var e event
		if err := json.Unmarshal(line, &e); err != nil {
			// A log still being written can end in a partial line.
			continue
		}
		p.event(&e)
	}
	return sc.Err()
}

func relevant(line []byte) bool {
	s := string(line[:min(len(line), 120)])
	for _, k := range []string{"SparkListenerJobStart", "SparkListenerJobEnd", "SparkListenerTaskEnd", "SparkListenerExecutorRemoved", "SparkListenerApplicationStart",
		"SparkListenerStageSubmitted", "SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"} {
		if strings.Contains(s, k) {
			return true
		}
	}
	return false
}

func (p *parser) event(e *event) {
	switch {
	// With adaptive execution, the plan at the start is a guess; every
	// re-plan sends the whole plan again, and the last one is what ran.
	case (strings.HasSuffix(e.Event, "SparkListenerSQLExecutionStart") ||
		strings.HasSuffix(e.Event, "SparkListenerSQLAdaptiveExecutionUpdate")) && e.ExecutionID != nil:
		p.plans[*e.ExecutionID] = e.PhysicalPlan

	case e.Event == "SparkListenerJobStart" && e.JobID != nil:
		// A batch application is the run's own: its other threads' jobs
		// carry no tag (tags are per thread) but are the run's too. finish
		// drops them if no job of the application was tagged.
		tagged := p.tagged(e.Properties["spark.job.tags"])
		if !tagged && p.name == connectServer {
			return
		}
		p.sawTag = p.sawTag || tagged
		exec := int64(-1)
		if v, err := strconv.ParseInt(e.Properties["spark.sql.execution.id"], 10, 64); err == nil {
			exec = v
		}
		if len(p.jobs) == 0 {
			p.first = len(p.run.Jobs)
		}
		p.jobs[*e.JobID] = len(p.run.Jobs)
		p.run.Jobs = append(p.run.Jobs, Job{ID: *e.JobID, App: p.app, ExecutionID: exec, Submitted: e.SubmissionTime,
			Tags: e.Properties["spark.job.tags"], StageIDs: e.StageIDs})
		for _, s := range e.StageIDs {
			p.stages[s] = true
			p.stageJob[s] = len(p.run.Jobs) - 1
		}

	case e.Event == "SparkListenerApplicationStart":
		p.start, p.name = e.Timestamp, e.AppName

	case e.Event == "SparkListenerExecutorRemoved":
		p.removed = append(p.removed, e.Timestamp)

	case e.Event == "SparkListenerJobEnd" && e.JobID != nil:
		if i, ok := p.jobs[*e.JobID]; ok {
			p.run.Jobs[i].Ended = true
			p.run.Jobs[i].Succeeded = e.JobResult != nil && e.JobResult.Result == "JobSucceeded"
			p.run.Jobs[i].Completed = e.CompletionTime
		}

	case e.Event == "SparkListenerStageSubmitted" && e.StageInfo != nil:
		if p.stages[e.StageInfo.ID] {
			st := p.stage(e.StageInfo.ID, e.StageInfo.Attempt)
			st.Name = e.StageInfo.Name
		}

	case e.Event == "SparkListenerTaskEnd" && e.StageID != nil && e.TaskInfo != nil:
		if !p.stages[*e.StageID] {
			return
		}
		t := Task{Job: p.stageJob[*e.StageID], Launched: e.TaskInfo.LaunchTime,
			DurationMs: e.TaskInfo.FinishTime - e.TaskInfo.LaunchTime, Failed: e.TaskInfo.Failed}
		if m := e.TaskMetrics; m != nil {
			t.InputBytes = m.Input.Bytes
			t.InputRecords = m.Input.Records
			t.ShuffleReadBytes = m.ShuffleRead.Remote + m.ShuffleRead.Local
			t.ShuffleReadRecords = m.ShuffleRead.Records
			t.ShuffleWriteBytes = m.ShuffleWrite.Bytes
			t.MemorySpilled = m.MemorySpilled
			t.DiskSpilled = m.DiskSpilled
			t.ResultBytes = m.ResultSize
		}
		st := p.stage(*e.StageID, e.StageAttempt)
		st.Tasks = append(st.Tasks, t)
	}
}

func (p *parser) tagged(tags string) bool {
	for _, t := range strings.Split(tags, ",") {
		if t == p.tag || strings.HasSuffix(t, p.suffix) {
			return true
		}
		for _, op := range p.ops {
			if strings.Contains(t, op) {
				return true
			}
		}
	}
	return false
}

// operationTags are what every operation tag of the sessions contains:
// SparkConnect_OperationTag_User_<user>_Session_<id>_Operation_<op>.
func operationTags(sessions []string) []string {
	var out []string
	for _, s := range sessions {
		if s != "" {
			out = append(out, "_Session_"+s+"_Operation_")
		}
	}
	return out
}

func (p *parser) stage(id, attempt int64) *Stage {
	key := fmt.Sprintf("%d/%d.%d", p.app, id, attempt)
	st, ok := p.run.Stages[key]
	if !ok {
		st = &Stage{ID: id, Attempt: attempt}
		p.run.Stages[key] = st
	}
	return st
}

// connectServer is the Spark Connect server's application name.
const connectServer = "org.apache.spark.sql.connect.service.SparkConnectServer"

// app is one application's log and start time.
type app struct {
	index int
	start int64
}

// Running is the run's jobs still running: those of live applications
// without an end event.
func (r *Run) Running() []Job {
	var out []Job
	for _, j := range r.Jobs {
		if !j.Ended && r.live[j.App] {
			out = append(out, j)
		}
	}
	return out
}

// waited counts the tasks of other jobs that started after the first job
// tagged tag was submitted and before its first task started: how long it
// stood in line, in tasks. Under FIFO, a report submitted behind a long job
// waits until every pending task of that job has started; with fair pools,
// it gets the next free slot.
func (r *Run) waited(tag string) int {
	var submitted, first int64
	ours := map[int]bool{}
	for i, j := range r.Jobs {
		if hasTag(j.Tags, tag) {
			ours[i] = true
			if submitted == 0 || j.Submitted < submitted {
				submitted = j.Submitted
			}
		}
	}
	if len(ours) == 0 {
		return 0
	}
	for _, st := range r.Stages {
		for _, t := range st.Tasks {
			if ours[t.Job] && (first == 0 || t.Launched < first) {
				first = t.Launched
			}
		}
	}
	n := 0
	for _, st := range r.Stages {
		for _, t := range st.Tasks {
			if !ours[t.Job] && t.Launched >= submitted && (first == 0 || t.Launched < first) {
				n++
			}
		}
	}
	return n
}

// hasTag reports whether a job's tags hold tag, set by SparkContext.addJobTag
// (as is) or by a Connect session (..._Tag_<tag>).
func hasTag(tags, tag string) bool {
	for _, t := range strings.Split(tags, ",") {
		if t == tag || strings.HasSuffix(t, "_Tag_"+tag) {
			return true
		}
	}
	return false
}

// SLIs measures the run. Durations are wall-clock and only used as a ratio
// within one stage (skew); everything else is a count Spark reports
// deterministically.
func (r *Run) SLIs() map[string]float64 {
	m := map[string]float64{
		"jobs":                float64(len(r.Jobs)),
		"jobs_unfinished":     0,
		"executors_released":  float64(r.ExecutorsReleased),
		"tasks":               0,
		"stages_retried":      0,
		"tasks_failed":        0,
		"shuffle_write_bytes": 0,
		"shuffle_read_bytes":  0,
		"input_bytes":         0,
		"input_records":       0,
		"spill_bytes":         0,
		"skew_ratio":          0,
		"exchanges":           0,
		"result_bytes":        0,
		"max_plan_operators":  0,
		"python_udfs":         0,
		"sort_merge_joins":    0,
		"broadcast_joins":     0,
		"partition_cap":       0,
	}
	m["jobs_unfinished"] = float64(len(r.Running()))
	m["report_waited_tasks"] = float64(r.waited("report"))
	for _, st := range r.Stages {
		if st.Attempt > 0 {
			m["stages_retried"]++
		}
		var records []int64
		for _, t := range st.Tasks {
			if t.Failed {
				m["tasks_failed"]++
				continue
			}
			m["tasks"]++
			m["shuffle_write_bytes"] += float64(t.ShuffleWriteBytes)
			m["shuffle_read_bytes"] += float64(t.ShuffleReadBytes)
			m["input_bytes"] += float64(t.InputBytes)
			m["input_records"] += float64(t.InputRecords)
			m["spill_bytes"] += float64(t.MemorySpilled + t.DiskSpilled)
			m["result_bytes"] += float64(t.ResultBytes)
			if t.ShuffleReadRecords > 0 {
				records = append(records, t.ShuffleReadRecords)
			}
		}
		if ratio := skew(records); ratio > m["skew_ratio"] {
			m["skew_ratio"] = ratio
		}
	}
	for _, plan := range r.Plans {
		m["exchanges"] += float64(Count(plan, "Exchange"))
		m["sort_merge_joins"] += float64(Count(plan, "SortMergeJoin"))
		m["broadcast_joins"] += float64(Count(plan, "BroadcastHashJoin") + Count(plan, "BroadcastNestedLoopJoin"))
		for _, op := range pythonOperators {
			m["python_udfs"] += float64(Count(plan, op))
		}
		if n := float64(Operators(plan)); n > m["max_plan_operators"] {
			m["max_plan_operators"] = n
		}
		if n := float64(PartitionCap(plan)); n > 0 && (m["partition_cap"] == 0 || n < m["partition_cap"]) {
			m["partition_cap"] = n
		}
	}
	return m
}

// skew is the most shuffle records one task read over the median, for
// stages that read a shuffle with enough tasks for a median to mean
// something.
func skew(records []int64) float64 {
	if len(records) < 4 {
		return 0
	}
	slices.Sort(records)
	median := records[len(records)/2]
	return float64(records[len(records)-1]) / float64(max(median, 1))
}

// Count counts operators named exactly op ("Exchange" is a shuffle,
// "BroadcastExchange" a broadcast) in the plan that ran: the final plan of an
// adaptive plan, else the whole tree. Reused exchanges are not counted.
func Count(plan, op string) int {
	n := 0
	for _, line := range strings.Split(treePart(plan), "\n") {
		if operator(line) == op {
			n++
		}
	}
	return n
}

// pythonOperators run Python code on the executors, row by row or in Arrow
// batches: every row leaves the JVM for a Python worker and comes back.
var pythonOperators = []string{"BatchEvalPython", "ArrowEvalPython", "MapInPandas", "MapInArrow",
	"FlatMapGroupsInPandas", "FlatMapGroupsInArrow", "AggregateInPandas", "WindowInPandas", "FlatMapCoGroupsInPandas"}

// Operators counts the operators of the plan that ran. Query stage
// wrappers that adaptive execution adds are not operators of the query.
func Operators(plan string) int {
	n := 0
	for _, line := range strings.Split(treePart(plan), "\n") {
		switch op := operator(line); {
		case op == "", strings.HasPrefix(op, "=="), strings.HasSuffix(op, "QueryStage"),
			op == "AdaptiveSparkPlan", op == "AQEShuffleRead":
		default:
			n++
		}
	}
	return n
}

var (
	// planNode is an operator of a plan tree and its number: "Exchange (5)".
	planNode = regexp.MustCompile(`\b(Exchange|Coalesce) \((\d+)\)`)
	// shuffleWidth is the partition count in an Exchange's arguments, such as
	// "hashpartitioning(day#1, country#2, 200), ENSURE_REQUIREMENTS, ...".
	shuffleWidth = regexp.MustCompile(`(\d+)\), [A-Z_]+`)
	coalesceTo   = regexp.MustCompile(`^\d+`)
)

// PartitionCap is the fewest partitions that a step of the plan that ran can
// spread its rows over, however much data comes: the count a shuffle writes,
// or the one a coalesce() leaves. Adaptive execution merges the partitions of
// a shuffle and splits skewed ones, but plans no wider shuffle, so a small
// count set by hand stays a cap with it on. 0 means no step has one.
//
// A shuffle into a single partition because the query needs it (a total, a
// LIMIT) does not count: nobody chose that number. repartition(1) does.
func PartitionCap(plan string) int {
	least := 0
	for _, node := range planNode.FindAllStringSubmatch(treePart(plan), -1) {
		args := arguments(plan, node[2], node[1])
		n := 0
		switch {
		case node[1] == "Coalesce":
			n, _ = strconv.Atoi(coalesceTo.FindString(args))
		case strings.HasPrefix(args, "SinglePartition, ENSURE_REQUIREMENTS"):
		case strings.HasPrefix(args, "SinglePartition"):
			n = 1
		default:
			if m := shuffleWidth.FindStringSubmatch(args); m != nil {
				n, _ = strconv.Atoi(m[1])
			}
		}
		if n > 0 && (least == 0 || n < least) {
			least = n
		}
	}
	return least
}

// arguments returns the "Arguments:" line of operator number id in the
// details that formatted explain output appends to the tree.
func arguments(plan, id, op string) string {
	_, details, ok := strings.Cut(plan, "\n("+id+") "+op)
	if !ok {
		return ""
	}
	details, _, _ = strings.Cut(details, "\n\n")
	_, args, _ := strings.Cut(details, "\nArguments: ")
	args, _, _ = strings.Cut(args, "\n")
	return args
}

// Has reports whether any plan contains an operator named op.
func (r *Run) Has(op string) bool {
	for _, plan := range r.Plans {
		if Count(plan, op) > 0 {
			return true
		}
	}
	return false
}

// treePart keeps the operator tree of a physical plan description and drops
// the per-operator details that formatted explain output appends. Of an
// adaptive plan, it keeps the final plan when there is one.
func treePart(plan string) string {
	plan = strings.TrimPrefix(plan, "== Physical Plan ==\n")
	if i := strings.Index(plan, "\n\n"); i >= 0 {
		plan = plan[:i]
	}
	if i := strings.Index(plan, "== Final Plan =="); i >= 0 {
		plan = plan[i+len("== Final Plan =="):]
		if j := strings.Index(plan, "== Initial Plan =="); j >= 0 {
			plan = plan[:j]
		}
	}
	return plan
}

// operator extracts the operator name from one line of a plan tree, such as
// "+- *(2) HashAggregate(keys=...)" or "   +- Exchange hashpartitioning(...)".
func operator(line string) string {
	s := strings.TrimLeft(line, " :+-")
	s = strings.TrimSpace(strings.TrimPrefix(s, "*"))
	if strings.HasPrefix(s, "(") {
		if i := strings.Index(s, ")"); i >= 0 {
			s = strings.TrimSpace(s[i+1:])
		}
	}
	end := strings.IndexAny(s, " ([")
	if end >= 0 {
		s = s[:end]
	}
	return s
}
