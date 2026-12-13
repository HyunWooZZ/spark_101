# L9 · The Join Changed Its Mind: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L9-1 Prediction

> Which join strategy does the old job get, and what size does the planner estimate for the big
> spenders before the run? How many rows will they really be?

## L9-1 Observation

> Compare the plan before the run with the final plan in the Spark UI's SQL tab. Which operators
> changed, and what does the AQEShuffleRead on the large side say?

## L9-2 Quiz

> 1. Why are the planner's size estimates after an aggregation or a filter often wrong, and what
>    does AQE use instead?
> 2. What is dynamic partition pruning, and which query shape benefits from it?
> 3. When would you still use a broadcast() hint, and what is the risk of one?
