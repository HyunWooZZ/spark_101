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
> 2. Why is coalesce(1) before a write a poor fix for many small files, even when the
>    table really is one small file?
> 3. Name two settings that steer partition coalescing, and what each one does.
> 4. A job calls coalesce(8) before a write and still gets 2 files; another calls repartition(8)
>    and gets 8. Explain both with what AQE did before them, and how you would check the real
>    partition count instead of reading it from the code.
