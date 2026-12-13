# L8 · Two Hundred Empty Partitions: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L8-1 Prediction

> How many tasks will the stage after the shuffle run, and how many files will the old job write
> for 240 rows? Why can the file count be lower than the task count?

## L8-1 Observation

> output_files and tasks before and after. What does AQEShuffleRead say in the final plan (Spark UI,
> SQL tab), and how did Spark pick the number of partitions?

## L8-2 Quiz

> 1. At which points in a query can adaptive execution change the plan, and why only there?
> 2. Why is coalesce(1) before a write a poor fix for many small files, even when it passes here?
> 3. Name two settings that steer partition coalescing, and what each one does.
