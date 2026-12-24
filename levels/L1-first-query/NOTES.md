# L1 · First Query: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L1-1 Prediction

> Your program runs on this machine. When it counts 600,000 rows, which machine does the
> counting: your Codespace, the driver pod, or the executor pods? How many pods do you expect
> to see doing work?

## L1-1 Observation

> What did `kubectl -n spark get pods` show while the program ran? Which pod is the driver, which
> are executors, and what did the Spark UI (http://localhost:30140) show for your job?

## L1-2 Prediction

> Read the old daily_revenue.py against the table's rules. Which does it break, and for each, will
> it make revenue_cents too high, too low, or leave it unchanged? And purchases?

## L1-3 Quiz

> 1. What is the difference between the Spark Connect client, the driver, and an executor?
> 2. Which lines of your L1-2 program are transformations and which is the action?
> 3. Finance asks you to "just print the table" for a quick look. Why is collect() on a large
>    DataFrame dangerous with Spark Connect, and what would you do instead?
