# L20 · The Raid

> 📖 Read first: your own NOTES.md files, L1 to L19
>
> 🎯 Quests: [L20-1](../quests/L20-1.md) 💀
>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Season finale night. The streamer is live, finance, live ops, and an analyst all depend on one nightly job, and the platform has a bad night: executors die after the second report and the Connect server restarts after the first. The job in `raid.py` is how it looked before you arrived.

## How to play it

The chaos comes at fixed phases:

![Timeline of the raid: revenue is written, the Connect server restarts, breaks are written, every executor is killed, and regulars are written.](../figures/l20-night.svg)

1. The job starts, with an analyst's exploration beside it, and writes finance's revenue.
2. The Connect server restarts. Which parts of the job lived in it?
3. Live ops' longest breaks, with the whale in the data.
4. Every executor dies. Which parts of the job lived on them?
5. The regulars, a join with the whale, and the job has to end with nothing left running.

So each run gets further than the last. Work like an on-call engineer:

1. **Predict first.** List every mistake you can find, with the level that taught it and the SLO or failure it will cause.
2. **Run, read the first failure, fix that, run again.** `quest check L20-1` prints the program's output, then each SLO.
3. **Keep the fixes general.** A retry that rebuilds the session works for any step; a fix for one symptom tends to break at the next phase.

## The mistakes, by level (spoilers below the line)

<details>
<summary>Open only after your prediction</summary>

| Mistake in raid.py | Level | What breaks |
|---|---|---|
| Revenue aggregated in pandas after `toPandas()` | L3 | `result_bytes` |
| `localCheckpoint()` to cut lineage, reused after executors die | L4 | the job fails reading lost blocks |
| No retry; session settings and the temp view assumed to survive a restart | L3, L14 | the job dies at the restart |
| Window partitioned by player alone | L10 | `skew_ratio` |
| Skewed join with default skew thresholds, broadcasts forbidden | L13 | `skew_ratio` |
| The exploration thread is never stopped | L16 | `jobs_unfinished` |

</details>

## Official docs

Everything you used is in the earlier guides. The new skill here is putting them together under pressure: [the SLO guide](../slo.md) explains every number the referee prints.
