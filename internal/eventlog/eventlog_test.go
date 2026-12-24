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
	if len(run.live) != 1 {
		t.Fatalf("%d live applications, want 1 (the second Connect attempt)", len(run.live))
	}
}

// aggregate is the plan of L8's report: two shuffles, and a last step that
// each variant writes its own way.
func aggregate(width, last, lastDetails string) string {
	return `== Physical Plan ==
AdaptiveSparkPlan (20)
+- == Final Plan ==
   ResultQueryStage (9), Statistics(sizeInBytes=8.0 EiB)
   +- AppendData (8)
` + last + `         +- * HashAggregate (6)
            +- AQEShuffleRead (5)
               +- ShuffleQueryStage (4), Statistics(sizeInBytes=1200.0 B, rowCount=50)
                  +- Exchange (3)
                     +- BatchScan lake.bronze.events (1)
+- == Initial Plan ==
   Exchange (12)
   +- BatchScan lake.bronze.events (1)


(1) BatchScan lake.bronze.events
Output [2]: [event_id#1, country#2]

(3) Exchange
Input [2]: [event_id#1, country#2]
Arguments: hashpartitioning(event_id#1, country#2, ` + width + `), ENSURE_REQUIREMENTS, [plan_id=375]

(5) AQEShuffleRead
Input [2]: [event_id#1, country#2]
Arguments: coalesced

` + lastDetails + `(12) Exchange
Input [2]: [event_id#1, country#2]
Arguments: hashpartitioning(event_id#1, country#2, 3), ENSURE_REQUIREMENTS, [plan_id=39]

(20) AdaptiveSparkPlan
Output: []
Arguments: isFinalPlan=true
`
}

func TestPartitionCap(t *testing.T) {
	exchange := func(args string) string {
		return "(7) Exchange\nInput [1]: [day#3]\nArguments: " + args + ", [plan_id=914]\n\n"
	}
	for _, c := range []struct {
		name, plan string
		want       int
	}{
		{"Spark's own count, merged by AQE", aggregate("200", "", ""), 200},
		{"a small count, with AQE on", aggregate("2", "", ""), 2},
		{"coalesce(1)", aggregate("200", "      +- Coalesce (7)\n", "(7) Coalesce\nInput [1]: [day#3]\nArguments: 1\n\n"), 1},
		{"repartition(1)", aggregate("200", "      +- Exchange (7)\n", exchange("SinglePartition, REPARTITION_BY_NUM")), 1},
		{"repartition(4, day)", aggregate("200", "      +- Exchange (7)\n", exchange("hashpartitioning(day#3, 4), REPARTITION_BY_NUM")), 4},
		{"a sort", aggregate("200", "      +- Exchange (7)\n", exchange("rangepartitioning(day#3 ASC NULLS FIRST, 200), ENSURE_REQUIREMENTS")), 200},
		{"rebalance", aggregate("200", "      +- Exchange (7)\n", exchange("RoundRobinPartitioning(200), REBALANCE_PARTITIONS_BY_NONE")), 200},
		{"a total needs one partition", aggregate("200", "      +- Exchange (7)\n", exchange("SinglePartition, ENSURE_REQUIREMENTS")), 200},
		{"no shuffle", "== Physical Plan ==\n* Project (2)\n+- BatchScan lake.bronze.events (1)\n\n\n(1) BatchScan lake.bronze.events\nOutput: []\n", 0},
	} {
		if got := PartitionCap(c.plan); got != c.want {
			t.Errorf("%s: PartitionCap = %d, want %d", c.name, got, c.want)
		}
	}
}

// The smoke test's queries keep Spark's default, and count rows: the single
// partition of a total is not a cap.
func TestPartitionCapOfTheSmokeTest(t *testing.T) {
	run, err := Read("testdata/smoke", "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if got := run.SLIs()["partition_cap"]; got != 200 {
		t.Errorf("partition_cap = %v, want 200", got)
	}
}
