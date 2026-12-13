# L11 · Partition by Design: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L11-1 Prediction

> With the table partitioned by day, how many rows does the lookup of three players read? Which
> layouts would let it read less, and what does each cost in files?

## L11-1 Observation

> input_records and output_files before and after. Which filter did the lookup's scan receive,
> and how many files did it read (Spark UI, SQL tab: the scan's metrics)?

## L11-2 Quiz

> 1. What is hidden partitioning, and what does it spare the people who write queries?
> 2. Why is identity partitioning on player_id a bad idea here, even though lookups would be
>    cheapest?
> 3. Bucketing in Iceberg also enables storage-partitioned joins. What are they, and what must
>    both tables share?
