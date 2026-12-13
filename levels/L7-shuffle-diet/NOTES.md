# L7 · Shuffle Diet: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L7-1 Prediction

> How many shuffles does the old tier_revenue.py do, and roughly how many rows does each one
> carry? Which join strategy do you expect for players, and why?

## L7-1 Observation

> shuffle_write_bytes before and after your change, and what each change contributed (try them
> one at a time).

## L7-2 Quiz

> 1. Describe what happens on the map side and the reduce side of a shuffle, and where the data
>    sits in between.
> 2. What does spark.sql.shuffle.partitions control, and what goes wrong when it is far too high
>    or far too low for the data?
> 3. Why does Catalyst not push `event_type = 'purchase'` below `dropDuplicates(["event_id"])` on
>    its own, even though it would be correct here?

## L7-3 Story

> Situation, task, action, result, with numbers from record/history.jsonl or the plans you read.
