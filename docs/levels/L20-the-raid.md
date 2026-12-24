# L20 · The Raid

> 📖 Read first: your own NOTES.md files, L1 to L19
> 🎯 Quest: L20-1 💀
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Season finale night. The streamer is live, finance, live ops, and an analyst all depend on one nightly job, and the platform has a bad night: executors die after the second report and the Connect server restarts after the first. The job in `raid.py` is how it looked before you arrived.

## How to play it

The chaos comes at fixed phases, so each run gets further than the last. Work like an on-call engineer:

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
