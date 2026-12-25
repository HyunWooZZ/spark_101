package figures

func l1Client() *Fig {
	return New("l1-client", "Your program only builds a plan. An action sends it to the server, which hands tasks to the executors; without an action nothing runs",
		"# With an action", "p=your program", "d=Connect server|the driver", "e=executors",
		"# Without one", "p2=your program", "d2=Connect server|the driver").
		Step(1, "p", 3, Blue, ">filter, groupBy: a plan").
		Step(2, "p", 36, Blue, ">writeTo: an action").Arrow("p", 36, "d", 40, Blue).
		Step(3, "d", 45, Orange, ">checks it, makes tasks").Arrow("d", 47, "e", 51, Orange).
		Step(4, "e", 53, Orange, "").Bar("e", 56, 83, Orange, "read files, compute").
		Arrow("e", 83, "d", 87, Green).Arrow("d", 87, "p", 91, Green).Step(5, "p", 93, Green, "<the table is written").
		Step(6, "p2", 3, Blue, ">filter, groupBy: a plan").Crash("p2", 40, ">the program ends").
		Step(7, "d2", 42, Red, "_>never hears of the plan")
}

func l1Rules() *Fig {
	return NewMap("l1-rules", "Four raw rows and what a report that adds them all up makes of them: only the first one is right to count",
		"a=purchase|event e1", "b=purchase|event e1, again", "c=purchase|event e2", "d=refund|event e3").
		Bar("a", 0, 14, Blue, "499").Step(1, "a", 20, Green, "=revenue 499, one purchase").
		Bar("b", 0, 14, Red, "499").Step(2, "b", 20, Red, "=delivered twice: another 499, another purchase").
		Bar("c", 0, 14, Red, "null").Step(3, "c", 20, Red, "=payment failed: no revenue, but one more row").
		Bar("d", 0, 14, Red, "499").Step(4, "d", 20, Red, "=not a purchase, but it has an amount")
}

func l2Recompute() *Fig {
	return New("l2-recompute", "Three actions on the same DataFrame: each one reads the whole table from the lake again",
		"p=your program", "e=executors", "l=bronze.events|612,000 rows").
		Step(1, "p", 3, Blue, ">paid.count()").Arrow("p", 3, "e", 5, Blue).Bar("e", 3, 29, Blue, "read, filter, dedupe").Arrow("l", 10, "e", 10, Blue).
		Step(2, "p", 36, Red, ">daily.writeTo()").Arrow("p", 36, "e", 38, Red).Bar("e", 36, 62, Red, "read, filter, dedupe").Arrow("l", 43, "e", 43, Red).
		Step(3, "p", 69, Red, ">by_country.writeTo()").Arrow("p", 69, "e", 71, Red).Bar("e", 69, 95, Red, "read, filter, dedupe").Arrow("l", 76, "e", 76, Red)
}

func l2Cache() *Fig {
	return New("l2-cache", "A cached DataFrame is filled by the first action and read by the later ones; it stays on the server until someone unpersists it",
		"# Cached, and given back", "p=your program", "m=the executors'|memory", "l=bronze.events",
		"# Nobody gives it back", "p2=your program", "m2=the executors'|memory", "o2=other teams").
		Step(1, "p", 3, Blue, ">cache(): a mark").
		Step(2, "p", 28, Blue, ">first action").Arrow("p", 28, "m", 33, Blue).Arrow("l", 33, "m", 33, Blue).
		Bar("m", 33, 82, Blue, "paid purchases").
		Step(3, "p", 54, Green, ">later actions").Arrow("m", 54, "p", 54, Green).
		Step(4, "p", 80, Green, ">unpersist()").Arrow("p", 80, "m", 82, Green).
		Bar("m2", 0, 98, Red, "paid purchases, with nobody left to read them").
		Step(5, "p2", 28, Blue, ">the program ends").
		Step(6, "o2", 54, Red, ">less memory for their work")
}

func l3Results() *Fig {
	return New("l3-results", "toPandas pulls every row through the shared driver into your program; a table write leaves the rows on the executors",
		"# events.toPandas()", "p=your program", "d=Connect server|every team's driver", "e=executors",
		"# A write to a table", "d2=Connect server|every team's driver", "e2=executors", "l2=the lake").
		Step(1, "e", 3, Blue, "").Bar("e", 6, 27, Blue, "all 612,000 rows").Arrow("e", 27, "d", 31, Red).
		Step(2, "d", 33, Red, "").Bar("d", 36, 57, Red, "all 612,000 rows").Arrow("d", 57, "p", 61, Red).
		Step(3, "p", 63, Red, "").Bar("p", 66, 87, Red, "all 612,000 rows").
		Step(4, "e2", 3, Blue, "").Bar("e2", 6, 31, Blue, "compute the result").Arrow("e2", 31, "l2", 35, Green).
		Bar("l2", 35, 58, Green, "the table's files").
		Arrow("e2", 33, "d2", 41, Green).Step(5, "d2", 43, Green, ">only hears which files were written")
}

func l3Restart() *Fig {
	return New("l3-restart", "A server restart takes the session with it: calls with the old session go on failing, a new session is empty, and the tables are untouched",
		"p=your program", "s=Connect server", "t=Iceberg tables|in the lake").
		Step(1, "p", 3, Blue, ">opens a session").Arrow("p", 3, "s", 7, Blue).Bar("s", 7, 31, Blue, "session, temp views").
		Crash("s", 35, "_killed").Step(2, "p", 35, Red, ">the next call fails").
		Bar("s", 56, 98, Gray, "a new server, with no sessions").
		Step(3, "p", 63, Red, ">and again").Lost("p", 63, "s", 67).
		Step(4, "p", 82, Green, ">a new session").Arrow("p", 82, "s", 86, Green).
		Bar("t", 7, 88, Green, "every committed table").Step(5, "t", 92, Green, "")
}

func l3AppendTwice() *Fig {
	return New("l3-append-twice", "Running a job again after a crash: append adds the same rows a second time, an atomic replace does not",
		"# append()", "j=the job", "t=the table",
		"# An atomic replace", "j2=the job", "t2=the table").
		Step(1, "j", 3, Blue, ">run 1 writes").Arrow("j", 3, "t", 8, Blue).Bar("t", 8, 58, Blue, "30 days").
		Crash("j", 27, ">fails before it can say so").
		Step(2, "j", 60, Blue, "").Note("j", 74, "run 2: the whole job").Arrow("j", 60, "t", 62, Blue).
		Bar("t", 61, 72, Blue, "30 days").Bar("t", 72, 83, Red, "30 days").Step(3, "t", 87, Red, "_<every day twice").
		Step(4, "j2", 3, Blue, ">run 1 writes").Arrow("j2", 3, "t2", 8, Blue).Bar("t2", 8, 58, Blue, "30 days").
		Crash("j2", 27, ">fails before it can say so").
		Step(5, "j2", 60, Blue, "").Note("j2", 74, "run 2: the whole job").Arrow("j2", 60, "t2", 62, Blue).
		Bar("t2", 61, 72, Green, "30 days").Step(6, "t2", 87, Green, "_<every day once")
}

func l4Lineage() *Fig {
	b := func(s string) Cell { return Cell{s, Blue} }
	r := func(s string) Cell { return Cell{s, Red} }
	return NewMap("l4-lineage", "The plan of each day contains the plans of all days before it, until the lineage is cut",
		"# Each day starts from the day before", "a=plan of day 1", "b=plan of day 2", "c=plan of day 3", "d=plan of day 30",
		"# After a cut", "e=plan of day 31").
		Log("a", 0, b("1")).
		Log("b", 0, b("1"), b("2")).Step(1, "b", 18, Blue, "=starts from day 1's plan, not from its result").
		Log("c", 0, b("1"), b("2"), b("3")).
		Log("d", 0, r("1"), r("2"), r("3"), r("..."), r("29"), r("30")).Step(2, "d", 38, Red, "=analyzed again for every action").
		Log("e", 0, Cell{"stored result", Green}, b("31")).Step(3, "e", 32, Green, "=reads the result, and starts small")
}

func l4Lost() *Fig {
	return NewMap("l4-lost", "What was on a dead executor and what Spark does about it: everything can be computed again except a local checkpoint",
		"a=a running task", "b=shuffle files", "c=cached blocks", "d=local checkpoint").
		Bar("a", 0, 27, Gray, "on the dead executor").Flow("a", 29, 37, Green, "").Step(1, "a", 40, Green, "=runs again on another executor").
		Bar("b", 0, 27, Gray, "on the dead executor").Flow("b", 29, 37, Green, "").Step(2, "b", 40, Green, "=the stage that wrote them runs again").
		Bar("c", 0, 27, Gray, "on the dead executor").Flow("c", 29, 37, Green, "").Step(3, "c", 40, Green, "=computed again from their lineage").
		Bar("d", 0, 27, Red, "on the dead executor").Flow("d", 29, 37, Red, "").Step(4, "d", 40, Red, "=the lineage was cut: nothing to compute it from")
}
