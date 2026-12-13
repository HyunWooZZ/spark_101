# L17 · Elastic Executors: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L17-1 Prediction

> With dynamic allocation on, when will executors be added and removed during the backfill? What
> could keep an idle executor from being removed?

## L17-1 Observation

> What did `kubectl -n team-finance get pods -w` show during the wait, before and after your change?
> Which setting made the difference?

## L17-2 Quiz

> 1. Why does dynamic allocation need shuffle tracking or an external shuffle service?
> 2. What does executor decommissioning do, and when is it worth enabling?
> 3. Spark releases executor pods; what else must happen for the cloud bill to shrink?
