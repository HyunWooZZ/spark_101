# L16 · One Server, Many Teams: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L16-1 Prediction

> When report.py exits, what happens to the exploration on the server? For how long?

## L16-1 Observation

> What did the Jobs tab show after the old program exited, and after yours? Which call stopped the
> exploration, and why does it not stop anything else?

## L16-2 Prediction

> Two threads, one application: the backfill submits first, the report a few seconds later. Under
> the default settings, when does the report's first task start? What would setting pools change
> without changing the mode?

## L16-2 Observation

> report_waited_tasks before and after each change you made, and why each change did (or did not)
> move it.

## L16-3 Quiz

> 1. What does a Spark Connect session isolate from other sessions on the same server, and what
>    does it not?
> 2. Compare one shared Connect server for every team with one server per team: what does each
>    cost, and what does each protect?
> 3. How would fair scheduler pools help finance's report when another team floods the server?
> 4. A colleague's Python UDF works in their notebook and fails on the shared server with
>    ModuleNotFoundError. Where does each part of their program run (the DataFrame code, the UDF,
>    a foreachBatch function), and how would you get the module there?
> 5. Why must the client's Python minor version match the server's for UDFs, and not for plain
>    DataFrame code?
