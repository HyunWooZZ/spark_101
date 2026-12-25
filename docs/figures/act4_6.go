package figures

func l11Skip() *Fig {
	return NewMap("l11-skip", "In a table partitioned by day, every file's range of players covers the wanted player, so a lookup by player reads them all; a lookup by day reads one",
		"# Table by day, lookup of one player: p0001234", "a=1 Sep", "b=2 Sep", "c=30 Sep",
		"# The same table, lookup of one day: 2 Sep", "d=1 Sep", "e=2 Sep", "f=30 Sep").
		Bar("a", 0, 29, Red, "p0000003 to p0019991").Step(1, "a", 33, Red, "=could hold p0001234: read").
		Bar("b", 0, 29, Red, "p0000001 to p0019998").
		Bar("c", 0, 29, Red, "p0000007 to p0019989").Step(2, "c", 33, Red, "=so could every other day: all are read").
		Bar("d", 0, 29, Gray, "another day").Step(3, "d", 33, Green, "=skipped, without opening the file").
		Bar("e", 0, 29, Green, "that day").
		Bar("f", 0, 29, Gray, "another day")
}

func l12Files() *Fig {
	r := func(s string) Cell { return Cell{s, Red} }
	g := func(s string) Cell { return Cell{s, Green} }
	return NewMap("l12-files", "Tasks with rows of every day write one file into every day; tasks with the rows of one day write one file",
		"# Rows spread at random", "a=task 1", "b=task 2", "c=task 48",
		"# Rows brought together by day", "d=task 1", "e=task 2").
		Log("a", 0, r("1 Sep"), r("2 Sep"), r("..."), r("30 Sep")).Step(1, "a", 38, Red, "=30 files, one in each day").
		Log("b", 0, r("1 Sep"), r("2 Sep"), r("..."), r("30 Sep")).
		Log("c", 0, r("1 Sep"), r("2 Sep"), r("..."), r("30 Sep")).Step(2, "c", 38, Red, "=48 tasks: up to 1,440 files").
		Log("d", 0, g("1 Sep")).Step(3, "d", 38, Green, "=one file").
		Log("e", 0, g("2 Sep"))
}

func l13Split() *Fig {
	return NewMap("l13-split", "AQE splits the skewed partition of one side into pieces and gives each piece a copy of the other side's partition",
		"# One partition of each side, one task", "a=task 1",
		"# Split by AQE", "b=task 1", "c=task 2", "d=task 3").
		Bar("a", 0, 63, Red, "the whale's events").Bar("a", 65, 78, Orange, "its total").Step(1, "a", 83, Red, "=one core").
		Bar("b", 0, 20, Blue, "events, 1 of 3").Bar("b", 22, 35, Orange, "its total").Step(2, "b", 40, Green, "=a piece, and a copy of the other side").
		Bar("c", 0, 20, Blue, "events, 2 of 3").Bar("c", 22, 35, Orange, "its total").
		Bar("d", 0, 20, Blue, "events, 3 of 3").Bar("d", 22, 35, Orange, "its total").Step(3, "d", 40, Green, "=no row is lost, none is there twice")
}

func l13Salt() *Fig {
	b := func(s string) Cell { return Cell{s, Blue} }
	o := func(s string) Cell { return Cell{s, Orange} }
	return NewMap("l13-salt", "Salting only the big side of a join loses rows, because the other side has no row for the new keys; it must be copied once per salt",
		"# Salt on the events only", "a=events", "b=totals",
		"# And the totals copied for every salt", "c=events", "d=totals").
		Log("a", 0, b("whale 0"), b("whale 1"), b("whale 2")).
		Log("b", 0, o("whale 0")).Step(1, "b", 40, Red, "=no partner for salts 1 and 2: rows vanish").
		Log("c", 0, b("whale 0"), b("whale 1"), b("whale 2")).Step(2, "c", 40, Green, "=three keys, so three tasks").
		Log("d", 0, o("whale 0"), o("whale 1"), o("whale 2")).Step(3, "d", 40, Green, "=every row finds its partner")
}

func l14Session() *Fig {
	return New("l14-session", "A temp view lives in the server's session: after a restart, a new session is empty and a query that names the view fails",
		"p=your program|holds plans", "s=Connect server|holds sessions", "l=the lake|holds tables").
		Step(1, "p", 3, Blue, ">makes the view paid").Arrow("p", 3, "s", 7, Blue).Bar("s", 7, 33, Blue, "session: view, cache").
		Arrow("s", 28, "l", 30, Green).Step(2, "l", 32, Green, "_report 1").
		Crash("s", 37, "_restart").
		Step(3, "p", 48, Blue, ">opens a new session").Arrow("p", 48, "s", 52, Blue).Bar("s", 52, 78, Gray, "new session: empty").
		Step(4, "p", 80, Red, ">reads the view").Arrow("p", 80, "s", 84, Red).Step(5, "s", 86, Red, "_no view paid")
}

func l15Manifest() *Fig {
	return New("l15-manifest", "The operator turns the manifest into a driver pod; the driver asks for executor pods, and the namespace's quota can refuse them",
		"y=you, or quest", "o=operator", "d=driver pod", "e=executor pods").
		Step(1, "y", 3, Blue, ">applies a SparkApplication").Arrow("y", 3, "o", 9, Blue).
		Step(2, "o", 13, Blue, ">submits it").Arrow("o", 13, "d", 19, Blue).Bar("d", 19, 34, Blue, "starts").
		Step(3, "d", 38, Orange, ">asks Kubernetes for executors").Arrow("d", 38, "e", 42, Green).Bar("e", 42, 60, Green, "executor 1").
		Arrow("d", 66, "e", 72, Red).Step(4, "e", 74, Red, "_executor 2: over the quota").
		Step(5, "d", 86, Red, ">asks again")
}

func l15Memory() *Fig {
	return NewMap("l15-memory", "An executor pod asks for its heap plus the overhead, and the quota counts the sum",
		"a=your manifest", "b=the pod", "c=the quota").
		Bar("a", 0, 44, Blue, "executor memory: 1,024 MiB").Step(1, "a", 66, Blue, "=what you wrote").
		Bar("b", 0, 44, Blue, "heap: 1,024 MiB").Bar("b", 44, 62, Orange, "384 MiB more").Step(2, "b", 66, Orange, "=heap and overhead").
		Bar("c", 0, 62, Red, "counts 1,408 MiB").Step(3, "c", 66, Red, "=for every such pod")
}

func l15TwoDeaths() *Fig {
	return NewMap("l15-two-deaths", "Memory can run out in the JVM heap, which Java reports, or in the rest of the pod, which the kernel ends",
		"# The heap is full", "a=JVM heap", "b=rest of the pod",
		"# The pod is full", "c=JVM heap", "d=rest of the pod").
		Bar("a", 0, 40, Red, "no room for one more row").Step(1, "a", 45, Red, "=OutOfMemoryError, in the log").
		Bar("b", 0, 14, Gray, "has room").
		Bar("c", 0, 14, Gray, "has room").
		Bar("d", 0, 40, Red, "Python, Arrow, libraries").Step(2, "d", 45, Red, "=OOMKilled, exit 137: no Java error")
}

func l16Abandoned() *Fig {
	return New("l16-abandoned", "A query goes on when the program that started it has ended, and other teams' tasks wait until the server notices",
		"p=your program", "s=Connect server", "o=other teams").
		Step(1, "p", 3, Blue, ">starts a query").Arrow("p", 3, "s", 7, Blue).Bar("s", 7, 34, Blue, "runs the query").
		Step(2, "p", 34, Blue, ">the program ends").Bar("s", 34, 86, Red, "still runs the query").
		Step(3, "o", 42, Red, "").Bar("o", 45, 86, Gray, "tasks wait for a free slot").
		Step(4, "s", 90, Gray, "_<minutes later: a timeout")
}

func l16Endless() *Fig {
	f := New("l16-endless", "Two endless tasks hold both slots, and no scheduling mode takes a slot back; with many short tasks a slot is free again soon",
		"# One job with two endless tasks", "a=slot 1", "b=slot 2", "r=the report",
		"# The same work in many short tasks", "c=slot 1", "d=slot 2", "q=the report").
		Bar("a", 0, 98, Red, "exploration").Bar("b", 0, 98, Red, "exploration").
		Step(1, "r", 20, Blue, "_submitted").Bar("r", 24, 84, Gray, "waits, in every scheduling mode").Step(2, "r", 88, Red, "").
		Step(3, "q", 20, Blue, "_submitted").Arrow("q", 22, "d", 30, Green)
	for i := range 6 {
		t := float64(i) * 16
		f.Bar("c", t, t+15, Orange, "")
		if i != 2 {
			f.Bar("d", t, t+15, Orange, "")
		}
	}
	return f.Bar("d", 32, 47, Green, "report").Step(4, "q", 40, Green, ">gets the next free slot")
}

func l16FIFO() *Fig {
	f := New("l16-fifo", "Under FIFO the report's first task starts after every waiting backfill task; under FAIR it gets the next free slot",
		"# FIFO", "a=executor slot", "r=the report",
		"# FAIR", "b=executor slot", "q=the report").
		Step(1, "r", 18, Blue, "_submitted").Bar("r", 22, 76, Red, "every backfill task goes first").Arrow("r", 76, "a", 80, Blue).
		Step(2, "q", 18, Blue, "_submitted").Arrow("q", 20, "b", 26, Green).Step(3, "q", 32, Green, ">one task later")
	for i := range 6 {
		t := float64(i) * 13.5
		label := "backfill"
		f.Bar("a", t, t+12.5, Orange, label)
		if i == 2 {
			f.Bar("b", t, t+12.5, Green, "report")
			continue
		}
		f.Bar("b", t, t+12.5, Orange, label)
	}
	return f.Bar("a", 81, 98, Green, "report").Bar("b", 81, 93.5, Orange, "backfill")
}

func l16WherePython() *Fig {
	return NewMap("l16-where-python", "DataFrame code runs on your machine, a foreachBatch function next to the driver, and a UDF on the executors, each with its own Python",
		"a=your machine", "b=driver pod", "c=executor pods").
		Bar("a", 0, 36, Blue, "DataFrame code: builds plans").Step(1, "a", 40, Blue, "=your Python, your libraries").
		Bar("b", 0, 36, Orange, "a foreachBatch function").Step(2, "b", 40, Orange, "=the server's Python and libraries").
		Bar("c", 0, 36, Orange, "a UDF").Step(3, "c", 40, Red, "=fails if version or library is missing")
}

func l17Elastic() *Fig {
	return New("l17-elastic", "Static executors are paid for while the job waits; with dynamic allocation they go back and come again",
		"# Static executors", "a=executor 1", "b=executor 2",
		"# Dynamic allocation", "c=executor 1", "d=executor 2").
		Bar("a", 0, 28, Blue, "table 1").Bar("a", 28, 74, Red, "idle, and billed").Bar("a", 74, 98, Blue, "table 2").
		Bar("b", 0, 28, Blue, "table 1").Bar("b", 28, 74, Red, "idle, and billed").Bar("b", 74, 98, Blue, "table 2").
		Step(1, "c", 3, Blue, "").Bar("c", 6, 28, Blue, "table 1").Bar("c", 28, 38, Gray, "idle").Step(2, "c", 42, Green, ">idle too long: released").
		Bar("d", 6, 28, Blue, "table 1").Bar("d", 28, 38, Gray, "idle").
		Step(3, "d", 72, Blue, "<tasks wait: a new one").Bar("d", 76, 98, Blue, "table 2").Bar("c", 76, 98, Blue, "table 2")
}

func l17Pinned() *Fig {
	return New("l17-pinned", "An executor that wrote shuffle files is kept after its idle time is over, because a later stage might still read them",
		"x=executor", "t=idle timer", "l=a later stage").
		Bar("x", 0, 24, Blue, "map tasks").Step(1, "x", 28, Orange, "").Bar("x", 31, 98, Orange, "idle, with shuffle files on its disk").
		Bar("t", 28, 54, Gray, "executorIdleTimeout").Step(2, "t", 58, Red, ">over, and the executor stays").
		Step(3, "l", 58, Gray, ">might read the files, some day")
}

func l17Decommission() *Fig {
	return New("l17-decommission", "Without decommissioning the blocks on a released executor are lost; with it they move to another executor first",
		"# Just removed", "a=executor 1", "b=executor 2",
		"# Decommissioned first", "c=executor 1", "d=executor 2").
		Bar("a", 0, 32, Blue, "shuffle and cache").Crash("a", 37, ">removed").
		Step(1, "b", 50, Red, ">needs the blocks: computes them again").
		Bar("c", 0, 32, Blue, "shuffle and cache").Step(2, "c", 37, Orange, ">copies its blocks").Arrow("c", 37, "d", 44, Green).
		Bar("d", 44, 98, Green, "has the blocks").Step(3, "c", 74, Gray, ">leaves")
}

func l18Replay() *Fig {
	return New("l18-replay", "A batch that was written but not committed in the checkpoint runs again after a restart; without the checkpoint, every batch does",
		"# The checkpoint survives", "c=checkpoint", "q=query", "t=the table",
		"# The checkpoint is gone too", "c2=checkpoint", "q2=query", "t2=the table").
		Step(1, "c", 3, Blue, ">offsets of batch 7").Arrow("c", 3, "q", 7, Blue).Bar("q", 7, 25, Blue, "batch 7").
		Arrow("q", 25, "t", 29, Blue).Step(2, "t", 33, Blue, ">batch 7 is written").Crash("q", 34, ">restart").
		Step(3, "c", 48, Orange, ">no commit for batch 7").Arrow("c", 48, "q", 52, Orange).Bar("q", 52, 70, Orange, "batch 7 again").
		Arrow("q", 70, "t", 74, Red).Step(4, "t", 76, Red, "_what now?").
		Bar("q2", 7, 25, Blue, "batch 7").Arrow("q2", 25, "t2", 29, Blue).Bar("t2", 29, 52, Blue, "batches 0 to 7").Crash("q2", 34, ">restart").Crash("c2", 34, ">its disk is gone").
		Step(5, "c2", 60, Red, ">empty: start at the beginning").Arrow("c2", 60, "q2", 64, Red).Bar("q2", 64, 86, Red, "batches 0 to 7").
		Arrow("q2", 86, "t2", 90, Red).Step(6, "t2", 92, Red, "_what now?")
}

func l18Watermark() *Fig {
	b := func(s string) Cell { return Cell{s, Blue} }
	return NewMap("l18-watermark", "The watermark follows the newest event time at a distance; a late event counts only while its window is still open",
		"# Watermark: one hour behind the newest event", "a=batch 1", "b=batch 2", "c=batch 2, too").
		Log("a", 0, b("10:20"), b("11:10"), b("12:00")).Step(1, "a", 34, Blue, "=newest is 12:00: the watermark becomes 11:00").
		Log("b", 0, Cell{"11:30", Green}).Step(2, "b", 34, Green, "=late, but its window (11 to 12) is open").
		Log("c", 0, Cell{"10:50", Red}).Step(3, "c", 34, Red, "=its window (10 to 11) is closed: ignored")
}

func l19Order() *Fig {
	return NewMap("l19-order", "Compaction writes new files while old snapshots still hold the small ones; expiring afterwards frees them, expiring before does not",
		"# Compact", "a=newest snapshot", "b=older snapshots",
		"# Then expire", "c=newest snapshot", "d=older snapshots",
		"# The other way round: expire, then compact", "e=newest snapshot", "f=the one before").
		Bar("a", 0, 30, Green, "one file per day").Step(1, "a", 34, Green, "=what readers open now").
		Bar("b", 0, 30, Red, "every small file").Step(2, "b", 34, Red, "=still in storage, still paid for").
		Bar("c", 0, 30, Green, "one file per day").
		Bar("d", 0, 30, Gray, "forgotten").Step(3, "d", 34, Green, "=nothing needs the small files: deleted").
		Bar("e", 0, 30, Green, "one file per day").
		Bar("f", 0, 30, Red, "every small file").Step(4, "f", 34, Red, "=holds them until you expire again")
}

func l20Night() *Fig {
	return New("l20-night", "The raid's night: the Connect server restarts after the revenue report, and every executor dies after the breaks report",
		"j=raid.py", "s=Connect server", "e=executors").
		Step(1, "j", 3, Blue, "").Bar("j", 6, 22, Blue, "revenue").
		Crash("s", 26, ">restarts").Step(2, "s", 44, Red, "_what of the job was in there?").
		Step(3, "j", 38, Blue, "").Bar("j", 41, 56, Blue, "breaks").
		Crash("e", 60, "all killed").Step(4, "e", 78, Red, "_what of the job was in there?").
		Step(5, "j", 74, Blue, "").Bar("j", 77, 93, Blue, "regulars")
}
