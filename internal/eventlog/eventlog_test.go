package eventlog

import "testing"

// testdata/smoke holds the event logs of the lab's smoke test from CI
// (scripts/lab-smoke.sh, run 49092618539): the server's first attempt,
// killed mid-test, and the attempt the operator started next.

func TestReadFindsTaggedJobsAcrossAttempts(t *testing.T) {
	run, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Jobs) == 0 {
		t.Fatal("no jobs tagged smoke")
	}
	for _, j := range run.Jobs {
		if !j.Succeeded {
			t.Errorf("job %d did not succeed", j.ID)
		}
	}
	other, err := Read("testdata/smoke", "not-a-tag")
	if err != nil {
		t.Fatal(err)
	}
	if len(other.Jobs) != 0 {
		t.Fatalf("%d jobs for a tag nobody used", len(other.Jobs))
	}
}

func TestSLIsFromTheSmokeTest(t *testing.T) {
	run, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	m := run.SLIs()
	if m["shuffle_write_bytes"] <= 0 || m["shuffle_read_bytes"] <= 0 {
		t.Errorf("the smoke test shuffles, got write %v read %v", m["shuffle_write_bytes"], m["shuffle_read_bytes"])
	}
	// Two runs read the 1000-row table several times (write, check, join).
	if m["input_records"] < 1000 {
		t.Errorf("input_records = %v, want at least 1000", m["input_records"])
	}
	if m["tasks_failed"] != 0 || m["stages_retried"] != 0 {
		t.Errorf("failures in a clean run: %v tasks, %v stages", m["tasks_failed"], m["stages_retried"])
	}
	if !run.Has("BroadcastHashJoin") {
		t.Error("the join ran as a broadcast hash join (AQE's final plan), but Has says no")
	}
	if run.Has("SortMergeJoin") {
		t.Error("SortMergeJoin is only in the initial plan, which did not run")
	}
}

const adaptive = `== Physical Plan ==
AdaptiveSparkPlan (35)
+- == Final Plan ==
   ResultQueryStage (22), Statistics(sizeInBytes=8.0 EiB)
   +- * BroadcastHashJoin Inner BuildRight (19)
      :- * HashAggregate (8)
      :  +- AQEShuffleRead (7)
      :     +- ShuffleQueryStage (6), Statistics(sizeInBytes=1200.0 B, rowCount=50)
      :        +- Exchange (5)
      :           +- BatchScan lake.smoke.events (1)
      +- BroadcastQueryStage (18)
         +- BroadcastExchange (17)
            +- ShuffleQueryStage (14)
               +- Exchange (13)
                  +- BatchScan lake.smoke.events (9)
+- == Initial Plan ==
   SortMergeJoin Inner (34)
   :- Exchange (25)
   +- Exchange (29)
   +- Exchange (30)


(1) BatchScan lake.smoke.events
Output [2]: [player_id#54L, amount#55L]
`

func TestCountReadsTheFinalPlan(t *testing.T) {
	for op, want := range map[string]int{"Exchange": 2, "BroadcastExchange": 1, "BroadcastHashJoin": 1, "SortMergeJoin": 0, "BatchScan": 2} {
		if got := Count(adaptive, op); got != want {
			t.Errorf("Count(%s) = %d, want %d", op, got, want)
		}
	}
}

func TestOperatorsSkipsStageWrappers(t *testing.T) {
	// BroadcastHashJoin, HashAggregate, Exchange, BatchScan, BroadcastExchange, Exchange, BatchScan.
	if got := Operators(adaptive); got != 7 {
		t.Errorf("Operators = %d, want 7", got)
	}
}

func TestResultBytes(t *testing.T) {
	run, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if run.SLIs()["result_bytes"] <= 0 {
		t.Error("tasks send results to the driver, but result_bytes is 0")
	}
}

// Jobs a session ran on another thread carry no user tag; the session's
// operation tags still find them.
func TestReadBySession(t *testing.T) {
	none, err := Read("testdata/smoke", "no-such-tag")
	if err != nil {
		t.Fatal(err)
	}
	if len(none.Jobs) != 0 {
		t.Fatalf("an unknown tag found %d jobs", len(none.Jobs))
	}
	got, err := Read("testdata/smoke", "no-such-tag", "789f50f7-07df-438a-b2e6-4dca99e49292")
	if err != nil {
		t.Fatal(err)
	}
	tagged, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Jobs) == 0 || len(got.Jobs) > len(tagged.Jobs)+10 {
		t.Fatalf("by session: %d jobs; by tag: %d", len(got.Jobs), len(tagged.Jobs))
	}
}

// The smoke test killed the first server attempt: its jobs cannot be
// running, whatever their end events say.
func TestRunningOnlyInLiveApp(t *testing.T) {
	run, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(run.Running()); n != 0 {
		t.Fatalf("%d jobs running after the smoke test, want 0", n)
	}
	for _, j := range run.Jobs {
		if j.App > run.Live {
			t.Fatalf("job %d in app %d after the live app %d", j.ID, j.App, run.Live)
		}
	}
}
