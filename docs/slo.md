# SLA, SLO, SLI: how every quest is graded

Read this before your first quest. Every mission and boss fight in Spark Quest is graded the way production data systems are judged: against explicit promises, with numbers measured from the outside.

## Three words, three different things

| Term | What it is | Who sets it | Example from L1 |
|---|---|---|---|
| **SLI** (Service Level Indicator) | A number you **measure** | The referee measures it | `wrong_rows`: rows of finance.daily_revenue that are missing, extra, or wrong |
| **SLO** (Service Level Objective) | The **target** for an SLI, internal to your team | Your team | `wrong_rows <= 0`, `shuffle_write_bytes <= 50 MiB` |
| **SLA** (Service Level Agreement) | The **promise** to another team or customer, with consequences when broken | Agreed with the consumer of your data | "One row per UTC day, exact to the cent, by 06:00" |

The order matters: the **SLA** is what someone else depends on. **SLOs** are the internal targets that keep you safely inside the SLA. **SLIs** tell you whether you are meeting them.

## How a quest uses them

A quest's page and `quest show` list its SLOs before you start, in plain words first; the page and `quest show --full` add the level's SLA and why each SLO has its target. `quest check <id>` prints a table like this when your program finishes:

```
   SLI                          measured  SLO              result
   completed                           1  >= 1             ✅
   wrong_rows                     0 rows  <= 0 rows        ✅
   shuffle_write_bytes          41.2 MiB  <= 50.0 MiB      ✅
```

A quest passes only when every SLO is met. `completed` is always included: your program must exit cleanly within the time limit.

## Where the numbers come from

You never grade yourself. quest generates the studio's events and, while writing them, computes the exact answer every report must give (the **ledger**). After your program exits, the **referee**:

- reads your output table from the lake and compares it with the ledger, row by row (**correctness**),
- reads Spark's event log for the jobs your program ran, found by the run's Spark Connect tag, and measures what Spark did: bytes shuffled, records read, spill, failed tasks and retried stages, the slowest task against the median, and the operators of the physical plan that ran (**execution**).

Execution SLIs are counts, not seconds. A Codespace and a CI runner differ in speed by tens of percent from one run to the next, so a time target would pass wrong code on a fast day and fail right code on a slow one. Bytes shuffled and operators in a plan are the same on every machine.

## Why this way? / Other options

- **Why measure from outside?** Your program's own output says what it *thinks* it did. A report that drops a day without noticing would print success. Real data teams reconcile against the source instead of trusting the pipeline's logs.
- **Why zero wrong rows?** Finance closes the books from these tables; one wrong day is a wrong month. Many real SLOs are ratios instead (99.9% of rows within an hour), which makes sense for dashboards where a tiny error is cheaper than perfection.
- **Why the slowest task over the median, not the average?** An average hides skew. If one task holds a whale player's rows and runs ten times longer, the average barely moves while the stage, and the report, waits for that one task.

## Further reading

- Google SRE Book, ["Service Level Objectives"](https://sre.google/sre-book/service-level-objectives/)
- Google SRE Workbook, ["Implementing SLOs"](https://sre.google/workbook/implementing-slos/)
