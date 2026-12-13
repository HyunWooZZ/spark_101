# L6 · Help the Optimizer: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L6-1 Prediction

> Where does the Python function in total_xp.py run, and what happens to each row on the way
> there and back? Which operator do you expect to see in the plan because of it?

## L6-2 Prediction

> bronze.events is partitioned by day. How many rows will the old recent_revenue.py read, and why
> can Iceberg not skip the other weeks for it?

## L6-3 Prediction

> Which expressions in item_revenue.py behave differently on Spark 4, what did each return on
> Spark 3, and was that right?

## L6-3 Observation

> The error classes you met, and what you changed for each. What would
> spark.sql.ansi.enabled=false have done to the table?

## L6-4 Quiz

> 1. Name three rewrites Catalyst makes on its own, and one thing that stops each of them.
> 2. When is a pandas or Arrow UDF the right tool, and what does it still cost?
> 3. A colleague filters with `to_date(event_time) == '2026-09-30'` and another with
>    `event_time >= '2026-09-30' AND event_time < '2026-10-01'`. Which one reads less, and how
>    would you check instead of guessing?
> 4. Name three expressions whose result changed between Spark 3 and Spark 4 because of ANSI mode,
>    and the try_* function or type that handles each.
