package figures

func l5Stages() *Fig {
	return New("l5-stages", "An Exchange ends a stage: the next stage can only start when every task of the one before it has written its shuffle output",
		"a=stage 1, task 1", "b=stage 1, task 2", "c=stage 2, task 1").
		Step(1, "a", 3, Blue, "").Bar("a", 6, 28, Blue, "scan, partial sum").Bar("a", 28, 44, Blue, "Exchange").
		Bar("b", 6, 42, Red, "scan, partial sum").Bar("b", 42, 58, Red, "Exchange").
		Step(2, "a", 49, Blue, ">written to local disk").
		Step(3, "b", 63, Red, ">the last one done").Arrow("b", 63, "c", 66, Blue).
		Bar("c", 6, 64, Gray, "waits for every task of stage 1").
		Step(4, "c", 69, Green, "").Bar("c", 72, 94, Green, "fetch, final sum")
}

func l5Exchange() *Fig {
	one := func(s string) Cell { return Cell{s, Blue} }
	two := func(s string) Cell { return Cell{s, Orange} }
	return NewMap("l5-exchange", "An Exchange on player and day brings each player's day into one partition, but leaves a player's days in several partitions",
		"# As read from the files", "a=partition 1", "b=partition 2",
		"# After an Exchange on (player, day)", "c=partition 1", "d=partition 2").
		Log("a", 0, one("p1 Mon"), two("p2 Mon"), one("p1 Tue")).
		Log("b", 0, one("p1 Mon"), two("p2 Tue"), one("p1 Tue")).
		Step(1, "a", 34, Red, "=p1's Monday is in both: nobody can count it").
		Log("c", 0, one("p1 Mon"), one("p1 Mon"), two("p2 Tue")).
		Step(2, "c", 34, Green, "=p1's Monday is in one place").
		Log("d", 0, one("p1 Tue"), one("p1 Tue"), two("p2 Mon")).
		Step(3, "d", 34, Red, "=p1 is still in both: count its days, shuffle again")
}

func l6UDF() *Fig {
	return New("l6-udf", "A Python UDF sends every batch of rows to a Python worker and back; built-in functions stay in the JVM",
		"# A Python UDF", "j=executor|JVM", "w=executor|Python worker",
		"# Built-in functions", "j2=executor|JVM").
		Step(1, "j", 3, Blue, ">rows are pickled").Arrow("j", 3, "w", 9, Blue).
		Step(2, "w", 11, Red, "").Bar("w", 14, 42, Red, "one call for each row").
		Arrow("w", 42, "j", 48, Blue).Step(3, "j", 50, Blue, ">results are unpickled").
		Step(4, "j", 88, Red, "<next batch").Arrow("j", 88, "w", 94, Red).
		Step(5, "j2", 3, Green, "").Bar("j2", 6, 47, Green, "the same rule, in generated code")
}

func l6Pruning() *Fig {
	return NewMap("l6-pruning", "A filter on the column lets Iceberg skip the files of other days; a filter on a function of the column reads them all first",
		"# A range on the column itself", "a=1 to 23 Sep", "b=24 to 30 Sep",
		"# A comparison with a string made from it", "c=1 to 23 Sep", "d=24 to 30 Sep").
		Bar("a", 0, 46, Gray, "skipped").Step(1, "a", 50, Green, "=partitions out of range: not opened").
		Bar("b", 0, 14, Blue, "read").
		Bar("c", 0, 46, Red, "read, then thrown away").Step(2, "c", 50, Red, "=no range Iceberg can compare: opened").
		Bar("d", 0, 14, Blue, "read")
}

func l7Shuffle() *Fig {
	return New("l7-shuffle", "In a shuffle every row is written to local disk and most rows cross the network before the next operator can use them",
		"a=executor 1", "b=executor 2").
		Step(1, "a", 3, Blue, "").Bar("a", 6, 23, Blue, "split by key").
		Step(2, "a", 27, Orange, "").Bar("a", 30, 45, Orange, "local disk").
		Bar("b", 6, 23, Blue, "split by key").Bar("b", 30, 45, Orange, "local disk").
		Arrow("a", 45, "b", 65, Red).Arrow("b", 45, "a", 65, Red).Step(3, "a", 55, Red, "over the network").
		Step(4, "b", 69, Blue, "").Bar("b", 72, 95, Blue, "merge, next step").Bar("a", 72, 95, Blue, "merge, next step")
}

func l7Swap() *Fig {
	c := func(s string) Cell { return Cell{s, Blue} }
	return NewMap("l7-swap", "Deduplicating before or after a filter can give different results when two rows share an event_id, so Catalyst does not swap them",
		"# Two rows with one event_id", "a=row A", "b=row B",
		"# Deduplicate, then keep what was paid", "d=may keep row B",
		"# Keep what was paid, then deduplicate", "e=keeps row A").
		Log("a", 0, c("e1"), c("purchase"), c("499")).
		Log("b", 0, c("e1"), c("purchase"), Cell{"null", Orange}).
		Step(1, "b", 35, Orange, "=dropDuplicates keeps either of the two").
		Log("d", 0, c("e1"), c("purchase"), Cell{"null", Red}).Step(2, "d", 35, Red, "=the filter drops it: nothing is left").
		Log("e", 0, c("e1"), c("purchase"), Cell{"499", Green}).Step(3, "e", 35, Green, "=499 is left")
}

func l8Fixed() *Fig {
	return NewMap("l8-fixed", "A fixed partition count is wrong for all but one data size: 400 are too many on an ordinary day, 2 are too few in launch week",
		"# 400 partitions, an ordinary day", "a=400 tasks",
		"# 2 partitions, a launch week", "b=task 1", "c=task 2", "d=the other cores").
		Ticks("a", 1, 45, 25, Gray).Step(1, "a", 50, Red, "=most get nothing, the rest a few rows").
		Bar("b", 0, 64, Red, "half of a launch week").Step(2, "b", 68, Red, "=huge, and it spills").
		Bar("c", 0, 61, Red, "the other half").
		Bar("d", 0, 64, Gray, "nothing to do").Step(3, "d", 68, Red, "=idle until both end")
}

func l8Merge() *Fig {
	return NewMap("l8-merge", "Adaptive execution merges the partitions a shuffle was planned with to fit the data, but cannot make more of them",
		"a=ordinary day|planned: 200", "b=launch week|planned: 200", "c=launch week|planned: 2").
		Ticks("a", 1, 32, 18, Blue).Flow("a", 36, 56, Green, "small: merged").Step(1, "a", 60, Green, "=one task, one file").
		Bar("b", 0, 5, Blue, "").Bar("b", 6, 11, Blue, "").Bar("b", 12, 17, Blue, "").Bar("b", 18, 23, Blue, "").Bar("b", 24, 29, Blue, "").
		Flow("b", 36, 56, Green, "big: kept apart").Step(2, "b", 60, Green, "=as many tasks as it takes").
		Bar("c", 0, 15, Red, "").Bar("c", 16, 31, Red, "").Flow("c", 36, 56, Red, "nothing to merge").Step(3, "c", 60, Red, "=two tasks, however big")
}

func l9Joins() *Fig {
	return NewMap("l9-joins", "A sort-merge join moves both sides across the network; a broadcast join copies the small side and leaves the big one in place",
		"# Sort-merge join", "a=big side", "b=small side",
		"# Broadcast hash join", "c=big side", "d=small side").
		Bar("a", 0, 40, Blue, "600,000 rows").Flow("a", 42, 56, Red, "").Step(1, "a", 60, Red, "=all of it moves, and is sorted").
		Bar("b", 0, 19, Orange, "a few hundred").Flow("b", 21, 56, Red, "").Step(2, "b", 60, Red, "=moves and is sorted too").
		Bar("c", 0, 40, Blue, "600,000 rows").Step(3, "c", 60, Green, "=stays where it is").
		Bar("d", 0, 19, Orange, "a few hundred").Flow("d", 21, 56, Green, "").Step(4, "d", 60, Green, "=a copy to every executor")
}

func l9Estimate() *Fig {
	return New("l9-estimate", "Before the run the planner can only guess the small side's size; adaptive execution measures it after its stage and plans the join again",
		"a=planner", "s=small side", "b=big side").
		Step(1, "a", 3, Red, ">guess: too big. Sort-merge join").Arrow("a", 3, "s", 7, Blue).
		Bar("s", 7, 45, Orange, "read, sum, keep a few players").Step(2, "s", 49, Orange, "_>measured: a few kilobytes").
		Bar("b", 7, 54, Blue, "read, write its shuffle files").
		Arrow("s", 51, "a", 57, Green).Step(3, "a", 59, Green, ">plans again: broadcast join").
		Step(4, "b", 60, Green, ">reads its own files, locally")
}

func l9DPP() *Fig {
	r := func(s string) Cell { return Cell{s, Red} }
	g := func(s string) Cell { return Cell{s, Gray} }
	return NewMap("l9-dpp", "With dynamic partition pruning the filtered dimension runs first and its keys decide which partitions of the fact table are read",
		"# Without it", "f=events|by day",
		"# With it", "d=calendar|finale days only", "e=events|by day").
		Log("f", 0, r("day 1"), r("day 2"), r("..."), r("day 29"), r("day 30")).Step(1, "f", 48, Red, "=read all, then join").
		Log("d", 0, Cell{"day 29", Orange}, Cell{"day 30", Orange}).Step(2, "d", 48, Orange, "=runs first: only two days are left").
		Log("e", 0, g("day 1"), g("day 2"), g("..."), Cell{"day 29", Green}, Cell{"day 30", Green}).Step(3, "e", 48, Green, "=only those two are read")
}

func l10Skew() *Fig {
	return New("l10-skew", "One task reads the partition with the heavy key; the others finish early and their cores wait until it is done",
		"a=task 1", "b=task 2", "c=task 3", "d=task 4|has the whale").
		Bar("a", 0, 14, Blue, "").Bar("b", 0, 16, Blue, "").Bar("c", 0, 13, Blue, "").
		Step(1, "b", 21, Gray, ">done early, and nothing else to do").
		Bar("d", 0, 70, Red, "a third of all rows").Step(2, "d", 74, Red, ">the stage ends here")
}

func l10WhoFixes() *Fig {
	return NewMap("l10-who-fixes", "What each operator sends for a heavy key: a sum sends one row per task, a join and a window send every row to one task",
		"a=sum|per player", "b=join|on player", "c=window|per player").
		Bar("a", 0, 21, Blue, "the whale's rows").Flow("a", 23, 45, Green, "one row per task").Step(1, "a", 49, Green, "=added up at once").
		Bar("b", 0, 21, Blue, "the whale's rows").Flow("b", 23, 45, Orange, "every row").Step(2, "b", 49, Orange, "=one task, unless AQE splits it").
		Bar("c", 0, 21, Blue, "the whale's rows").Flow("c", 23, 45, Red, "every row").Step(3, "c", 49, Red, "=one task: it needs them side by side")
}

func l10Salt() *Fig {
	b := func(s string) Cell { return Cell{s, Blue} }
	return NewMap("l10-salt", "Salted pieces of a sum can be added up, but a window over salted pieces compares rows that were never neighbors",
		"# A sum, with a salt from 0 to 1", "a=whale, salt 0", "b=whale, salt 1",
		"# The longest break, with the same salt", "c=whale, salt 0", "d=whale, salt 1").
		Bar("a", 0, 20, Blue, "sum: 700").Bar("b", 0, 20, Blue, "sum: 500").Step(1, "b", 26, Green, "=add the parts: 1,200. Right").
		Log("c", 0, b("9:00"), b("9:40")).Step(2, "c", 26, Red, "=a break of 40 minutes that never was").
		Log("d", 0, b("9:10")).Step(3, "d", 26, Red, "=the event that would have shown it")
}
