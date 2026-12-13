# L3 · The Driver Is Not a Database: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L3-1 Prediction

> The old player_stats.py works on small data. Which machines hold all of bronze.events at
> some point while it runs, and what happens to each of them as the table grows tenfold?

## L3-2 Prediction

> The server dies right after the write. What does the old revenue_job.py do then? If you simply
> ran the whole job again, what would finance.daily_revenue contain?

## L3-2 Observation

> What did your program see when the server died (the exception, how long until it worked
> again)? What made the retry safe?

## L3-3 Quiz

> 1. What does the driver keep in memory that an executor does not? Add what a Spark Connect
>    server keeps on top of that.
> 2. After a server restart, which of these survive: a session, a cached DataFrame, a temporary
>    view, an Iceberg table? Why?
> 3. When is append() the right write, and what would make it safe to retry?
