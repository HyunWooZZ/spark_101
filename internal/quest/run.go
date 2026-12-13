package quest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/apache/iceberg-go/catalog/rest"

	"spark101/internal/eventlog"
	"spark101/internal/gen"
	"spark101/internal/lake"
	"spark101/internal/referee"
)

// Runner runs quests against the lab.
type Runner struct {
	Root string
	Out  io.Writer
}

func (r *Runner) printf(format string, a ...any) { fmt.Fprintf(r.Out, format, a...) }

// Check runs q and grades it. prepared is true when quest only asked the
// learner for something first (a prediction) and ran nothing.
func (r *Runner) Check(ctx context.Context, l *Level, q *Quest) (passed, prepared bool, sli map[string]float64, err error) {
	missing, err := missingSections(l.NotesPath(), q.Predict)
	if err != nil {
		return false, false, nil, err
	}
	if len(missing) > 0 {
		r.printf("📝 Before running, write your prediction in %s under: %s\n",
			rel(r.Root, l.NotesPath()), strings.Join(missing, ", "))
		r.printf("   A prediction you check against the result is how this sticks.\n")
		return false, true, nil, nil
	}
	if q.Run == nil {
		sli = map[string]float64{"completed": 1}
	} else {
		switch q.Run.Kind {
		case "", "report", "sparkapp":
			sli, err = r.report(ctx, l, q)
		default:
			err = fmt.Errorf("%s: unknown run kind %q", q.ID, q.Run.Kind)
		}
		if err != nil {
			return false, false, nil, err
		}
	}
	missing, err = missingSections(l.NotesPath(), q.Answer)
	if err != nil {
		return false, false, nil, err
	}
	sli["notes_missing"] = float64(len(missing))
	passed = r.grade(q, sli)
	if len(missing) > 0 {
		r.printf("\n📝 Still to write in %s: %s\n", rel(r.Root, l.NotesPath()), strings.Join(missing, ", "))
	}
	return passed, false, sli, nil
}

// report runs a report quest: data, the learner's program, the referee.
func (r *Runner) report(ctx context.Context, l *Level, q *Quest) (map[string]float64, error) {
	run := q.Run
	outputs := run.AllOutputs()
	type graded struct {
		Output
		ans  answer
		want func() referee.Want
	}
	var gs []graded
	var adds []func(time.Time, []gen.Event)
	for _, o := range outputs {
		ans, err := findAnswer(o.Answer)
		if err != nil {
			return nil, err
		}
		add, want := ans.start()
		adds = append(adds, add)
		gs = append(gs, graded{o, ans, want})
	}
	if err := ensureServer(ctx, r.printf); err != nil {
		return nil, err
	}
	cat, err := lake.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("the lake's catalog: %w (is the lab up? `quest doctor`)", err)
	}

	start := time.Now()
	r.printf("🗂️  Checking %s (%d days, %d events a day)...\n", gen.EventsTable, run.Data.Days, run.Data.EventsPerDay)
	wrote, err := gen.Ensure(ctx, cat, run.Data, adds...)
	if err != nil {
		return nil, err
	}
	if wrote {
		r.printf("   wrote it in %s (written once; later checks reuse it)\n", time.Since(start).Round(time.Second))
	}
	for _, g := range gs {
		if err := lake.Drop(ctx, cat, g.Table); err != nil {
			return nil, fmt.Errorf("dropping %s before the run: %w", g.Table, err)
		}
	}

	tag := strings.ReplaceAll(strings.ToLower(q.ID), "-", "_") + fmt.Sprintf("_%d", time.Now().UnixNano())
	ph, err := newPhases(r.Root, tag, run.Chaos, r.printf)
	if err != nil {
		return nil, err
	}
	wctx, stopWatch := context.WithCancel(ctx)
	go ph.watch(wctx)
	var ok bool
	if run.Kind == "sparkapp" {
		ok = r.app(ctx, l, run, tag)
	} else {
		r.printf("▶️  Running %s (Spark Connect tag %s)\n", rel(r.Root, filepath.Join(l.dir, run.Program)), tag)
		ok = r.program(ctx, l, run, tag, ph.dir)
	}
	stopWatch()
	if err := ph.error(); err != nil {
		return nil, err
	}

	sli := map[string]float64{"completed": 0, "wrong_rows": 0}
	if ok {
		sli["completed"] = 1
	}
	if len(run.Chaos) > 0 {
		sli["chaos_missed"] = float64(ph.missed())
		if ph.missed() > 0 {
			r.printf("\n❌ The program never reached a phase where quest injects a failure. Keep the studio.phase(...) calls of the starter code.\n")
		}
	}
	sli["output_files"], sli["output_snapshots"] = 0, 0
	for _, g := range gs {
		sli["wrong_rows"] += r.compare(ctx, cat, g.Table, g.ans, g.want())
		if n, err := lake.Files(ctx, cat, g.Table); err == nil {
			sli["output_files"] += float64(n)
		}
		if n, err := lake.Snapshots(ctx, cat, g.Table); err == nil {
			sli["output_snapshots"] += float64(n)
		}
	}

	er, err := r.eventLog(ctx, tag, sessions(ph.dir)...)
	if err != nil {
		r.printf("\n⚠️  Reading the event log: %v\n", err)
	} else {
		if len(er.Jobs) == 0 && ok {
			r.printf("\n⚠️  No Spark jobs carry this run's tag. Did the program get its session from studio.session()?\n")
		}
		for k, v := range er.SLIs() {
			sli[k] = v
		}
		if run.Kind != "sparkapp" {
			r.cancelLeftovers(ctx, er)
		}
	}
	return sli, nil
}

// compare grades one output table and returns its wrong rows; a missing or
// unreadable table counts every expected row as wrong.
func (r *Runner) compare(ctx context.Context, cat *rest.Catalog, table string, ans answer, want referee.Want) float64 {
	at, err := lake.Scan(ctx, cat, table, append(append([]string{}, ans.keys...), ans.values...)...)
	switch {
	case errors.Is(err, lake.ErrNoTable):
		r.printf("\n❌ %s does not exist: the program must create it.\n", table)
		return float64(len(want))
	case err != nil:
		r.printf("\n❌ Reading %s: %v\n", table, err)
		return float64(len(want))
	}
	defer at.Release()
	d, err := referee.Compare(at, ans.keys, ans.values, want)
	if err != nil {
		r.printf("\n❌ %s: %v\n", table, err)
		return float64(len(want))
	}
	if d.Rows() > 0 {
		r.printf("\n🔎 %s differs from the ledger: %d missing, %d extra, %d wrong rows. For example:\n",
			table, d.Missing, d.Extra, d.Wrong)
		for _, e := range d.Examples {
			r.printf("   - %s\n", e)
		}
	}
	return float64(d.Rows())
}

// program runs the learner's Python program as a Spark Connect client and
// streams its output, indented. It reports whether the program exited 0.
func (r *Runner) program(ctx context.Context, l *Level, run *Run, tag, phaseDir string) bool {
	timeout := run.Timeout.Duration
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, "uv", "run", "--quiet", "--project", r.Root,
		"python", filepath.Join(l.dir, run.Program))
	cmd.Dir = l.dir
	// uv starts python as its own child. On timeout, kill them both (the
	// process group), and never wait long for a grandchild that still holds
	// the output: a Python stuck at exit kept quest waiting for an hour.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second
	cmd.Env = append(os.Environ(),
		"SPARK_REMOTE=sc://"+ConnectAddr,
		"QUEST_TAG="+tag,
		"QUEST_PHASE_DIR="+phaseDir,
		"PYTHONPATH="+filepath.Join(r.Root, "python"),
		"PYTHONUNBUFFERED=1",
	)
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	done := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			r.printf("   │ %s\n", sc.Text())
		}
		close(done)
	}()
	err := cmd.Run()
	pw.Close()
	<-done
	switch {
	case cctx.Err() == context.DeadlineExceeded:
		r.printf("   ⏱️  stopped after %s\n", timeout)
		return false
	case err != nil:
		r.printf("   ✗ %v\n", err)
		return false
	}
	return true
}

// eventLog reads the run's jobs from Spark's event logs. The server writes
// them as events arrive, but a job's end can land a moment after the
// client returns, so it waits up to 15 seconds for every job to end.
func (r *Runner) eventLog(ctx context.Context, tag string, sessions ...string) (*eventlog.Run, error) {
	dir := filepath.Join(r.Root, ".quest", "spark-events")
	deadline := time.Now().Add(15 * time.Second)
	for {
		run, err := eventlog.Read(dir, tag, sessions...)
		if err != nil {
			return nil, err
		}
		if len(run.Running()) == 0 || time.Now().After(deadline) {
			return run, nil
		}
		select {
		case <-ctx.Done():
			return run, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// sessions reads the Connect session IDs studio.session() recorded.
func sessions(dir string) []string {
	b, err := os.ReadFile(filepath.Join(dir, "sessions"))
	if err != nil {
		return nil
	}
	return strings.Fields(string(b))
}

// cancelLeftovers cancels the jobs a program left running on the shared
// server (graded as jobs_unfinished first), through the Spark UI, so they
// do not slow down the next run.
func (r *Runner) cancelLeftovers(ctx context.Context, er *eventlog.Run) {
	n := 0
	client := &http.Client{Timeout: 5 * time.Second}
	for _, j := range er.Running() {
		url := fmt.Sprintf("http://%s/jobs/job/kill/?id=%d", UIAddr, j.ID)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			r.printf("   cancelling job %d through the Spark UI: %v\n", j.ID, err)
			continue
		}
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			r.printf("   cancelling job %d through the Spark UI: %s\n", j.ID, resp.Status)
		}
		n++
	}
	if n == 0 {
		return
	}
	r.printf("\n🧹 Your program left %d jobs running on the shared server; quest cancelled them.\n", n)
	// A job that does not end is still everyone's problem: as a last
	// resort, restart the server.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(2 * time.Second)
		left, err := eventlog.Read(filepath.Join(r.Root, ".quest", "spark-events"), er.Tag, er.Sessions...)
		if err != nil {
			break
		}
		if len(left.Running()) == 0 {
			return
		}
	}
	r.printf("   They did not stop; restarting the Spark Connect server.\n")
	if err := crash(ctx, "quest-role=connect-server"); err == nil {
		_ = ensureServer(ctx, r.printf)
	}
}

// grade prints the SLO table and reports whether every SLO is met.
func (r *Runner) grade(q *Quest, sli map[string]float64) bool {
	slos := append([]SLO{{SLI: "completed", Op: ">=", Target: 1}}, q.SLOs...)
	if _, ok := sli["chaos_missed"]; ok {
		slos = append(slos, SLO{SLI: "chaos_missed", Op: "<=", Target: 0, Unit: "failures"})
	}
	if len(q.Answer) > 0 {
		slos = append(slos, SLO{SLI: "notes_missing", Op: "<=", Target: 0, Unit: "sections"})
	}
	r.printf("\n   %-22s %14s  %-16s %s\n", "SLI", "measured", "SLO", "result")
	passed := true
	for _, s := range slos {
		v, ok := sli[s.SLI]
		mark := "✅"
		if !ok || !s.Met(v) {
			mark, passed = "❌", false
		}
		measured := "—"
		if ok {
			measured = format(v, s.Unit)
		}
		r.printf("   %-22s %14s  %-16s %s\n", s.SLI, measured, s.Op+" "+format(s.Target, s.Unit), mark)
	}
	return passed
}

func format(v float64, unit string) string {
	switch unit {
	case "bytes":
		switch {
		case v >= 1<<30:
			return fmt.Sprintf("%.1f GiB", v/(1<<30))
		case v >= 1<<20:
			return fmt.Sprintf("%.1f MiB", v/(1<<20))
		case v >= 1<<10:
			return fmt.Sprintf("%.1f KiB", v/(1<<10))
		}
		return fmt.Sprintf("%.0f B", v)
	case "x":
		return fmt.Sprintf("%.1fx", v)
	}
	s := fmt.Sprintf("%g", v)
	if unit != "" {
		s += " " + unit
	}
	return s
}

func rel(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil {
		return r
	}
	return p
}
