# L10 · The Whale: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L10-1 Prediction

> Which stage will have one huge task, and roughly what share of the rows will it read? Will
> adaptive execution split it? Why or why not?

## L10-1 Observation

> skew_ratio before and after, and the max and median "Shuffle Read Records" of the window stage
> in the Spark UI.

## L10-2 Quiz

> 1. What does AQE's skew join do with a skewed partition, and what must be true of the join for
>    it to apply?
> 2. Why does a groupBy("player_id").count() on this data not suffer from the whale, while the
>    window does?
> 3. Explain salting with an example: what do you add to the key, and how do you combine the
>    partial results?

## L10-3 Story

> Situation, task, action, result, with numbers from record/history.jsonl.
