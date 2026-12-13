# L15 · Your Own Cluster: notes

> Write in your own words. Lines starting with ">" are prompts and do not count.

## L15-1 Prediction

> Which pods will appear in team-finance, in which order, and who creates each one (the operator,
> the driver, Kubernetes)?

## L15-1 Observation

> What did `kubectl -n team-finance get pods -w` show? How much memory does the executor pod ask
> for, and why is that more than spark.executor.memory?

## L15-2 Prediction

> How much memory will the old nightly-app.yaml ask Kubernetes for, pod by pod? Which pod does
> the quota refuse?

## L15-2 Observation

> What you changed, and the memory each pod asks for now.

## L15-3 Quiz

> 1. An executor dies with OOMKilled (exit 137) in one case and with java.lang.OutOfMemoryError
>    in another. What ran out in each, and what would you change for each?
> 2. Describe Spark's unified memory model: which regions are there, and what is spill?
> 3. Name three things that live outside the JVM heap in an executor pod running PySpark.
