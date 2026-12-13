# L2 · The Lazy Report: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L2-1 Prediction

> How many times does the old finance_reports.py read bronze.events? Name the line that
> triggers each read. What will input_records be, roughly?

## L2-1 Observation

> What did input_records measure before and after your fix? In the Spark UI's Storage tab
> (http://localhost:30140/storage/), what did the cached DataFrame look like while it existed?

## L2-2 Quiz

> 1. You misspell a column name in a filter on line 10 and the first action is on line 30.
>    With Spark Connect, which line raises the error, and why there?
> 2. Why can `print(df.columns)` in a loop slow a Spark Connect program down, when it reads no data?
> 3. Your program cached a DataFrame and exited without unpersist(). Who is still paying for it,
>    and until when?
