# Spark Quest reference solutions

Reference solutions and deliberately wrong variants, used by CI to prove
every level is fair (scripts/verify-level.sh on main). Look only after you
pass a quest: writing it yourself is the point.

## What every reference keeps to

The references show how we would write the job at work, not only what passes:

- filter before deduplicating, and compute an input that several steps read once;
- cache only the columns in use, and give the cache back in a `finally`;
- retry only `PySparkException`, never `AnalysisException`, a limited number of
  times, and let the last failure out;
- write so that a second run changes nothing, and drop tables only the job uses;
- stop what the job started (a tagged query) also when the job fails;
- close the session (`spark.stop()`), and do not count on it for the cache.

A wrong variant has one mistake, the one its docstring names. An alternative
that passes says what it costs (`expect.txt`).
