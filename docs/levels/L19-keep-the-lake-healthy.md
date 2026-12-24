# L19 · Keep the Lake Healthy

> 📖 Read first: *Learning Spark* (2nd ed.), chapter 9 ("Building Reliable Data Lakes")
> 🎯 Quests: L19-1 🔵 · L19-2 🎤
> ▶️ Work from `quest show`: it has everything a quest needs, and links back to the sections to read here. New to SLOs? [How grading works](../slo.md)

## The story

Another team's ingest commits once per day of data, three small files each, and never looks back. Its table now has about ninety files and thirty snapshots, and every snapshot pins its files in storage. The table is yours to maintain.

## Core ideas

### 1. What accumulates

```
each commit ──▶ a snapshot ──▶ a manifest list ──▶ manifests ──▶ data files
```

Frequent commits leave small files (slow to plan and read), many snapshots (each keeps its files reachable for time travel), and many small manifests (slow planning).

### 2. The routine, as Spark procedures

| Procedure | Does | Note |
|---|---|---|
| `rewrite_data_files` | compacts small files into fewer, larger ones (`strategy => 'sort'` also sorts) | writes a new snapshot; old files stay referenced by old snapshots |
| `expire_snapshots` | forgets snapshots older than `older_than` (default: 5 days), keeping `retain_last`; deletes files no snapshot references | ends time travel to them |
| `rewrite_manifests` | merges small manifests | faster planning |
| `remove_orphan_files` | deletes files no metadata references (failed writes) | use an `older_than` margin |

Order matters: compact first, then expire, so the pre-compaction files become unreferenced and are deleted.

!!! warning "Keeping one snapshot is not a default"
    This table is rebuilt every night and nobody reads it during the window, so its SLA keeps no history. On most tables that would be a mistake: a long query or a stream that still reads an expired snapshot fails when its files are gone, and there is no way back from a bad write. Iceberg's default of five days is there for them. Expire what nobody needs, not everything you can.

### 3. Running it beside writers

Compaction commits like any writer. When a streaming job commits during a rewrite, Iceberg's optimistic concurrency detects the conflict; `partial-progress.enabled` commits finished groups as it goes, and retries handle the rest. Production schedules the routine (a nightly job, or a managed service) per table.

## Why this way? / Other options

> 🚧 **Read this after you pass the level.** It compares designs, and some of that gives a solution away.

- **Why not only fix the writer (L12)?** You often do not own it, and streaming writes commit small files by nature. Distribution at the source and compaction afterwards work together.
- **Why keep one snapshot here?** Nobody reads this table's history, and it can be rebuilt. Tables with readers, streams, or audits keep days.

## What changed since the book

- The book covers Delta Lake's `OPTIMIZE` and `VACUUM`; Iceberg's procedures are the equivalents, and catalogs like Lakekeeper or managed services can run them for you.

## Official docs

- [Iceberg Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
- [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
