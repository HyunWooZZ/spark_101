# L17 · Elastic Executors: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L17-1 Prediction

> Dynamic allocation is on, and the executors idle for a minute. Why might none of them be removed?

## L17-1 Observation

> What did `kubectl -n team-finance get pods -w` show during the wait, before and after your change?
> Which setting made the difference, and what was its default?

## L17-2 Prediction

> With your L17-1 manifest, will executors go back during the wait now that the events are cached?
> What will the second use of the events cost after your fix?

## L17-2 Observation

> executors_released before and after, and which trade you chose (and why).

## L17-3 Quiz

> 1. Why does dynamic allocation need shuffle tracking or an external shuffle service?
> 2. What does executor decommissioning do, and when is it worth enabling?
> 3. Spark releases executor pods; what else must happen for the cloud bill to shrink?
