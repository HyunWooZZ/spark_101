"""Partition Studio's helpers for learner programs.

quest runs your program with SPARK_REMOTE (the lab's Spark Connect server),
QUEST_TAG (a tag for this run), and QUEST_PHASE_DIR (where phases are
announced) in its environment.

- session() connects to the server and tags every operation of the run, so
  the referee can find what your program did in Spark's event log. In a
  SparkApplication quest submitted (QUEST_BATCH set), it returns the
  application's own session instead.
- checkpoint(name) is where a streaming query keeps its progress (Act 5).
- phase(name) marks a point in your program where a boss fight may inject a
  failure. Keep the phase() calls of the starter code where they are.
"""

import os
import time
from pathlib import Path

from pyspark.sql import SparkSession

DEFAULT_REMOTE = "sc://localhost:30152"

_cleared = False


def session() -> SparkSession:
    """A new Spark Connect session to the lab's server, tagged for this run.

    Each call opens a new session. After the server restarted, the old
    session is gone for good: call session() again for a working one.
    """
    global _cleared
    if os.environ.get("QUEST_BATCH"):
        return _batch_session()
    remote = os.environ.get("SPARK_REMOTE", DEFAULT_REMOTE)
    spark = SparkSession.builder.remote(remote).create()
    _short_retries(spark)
    tag = os.environ.get("QUEST_TAG")
    if tag:
        # Tags are per thread: this one marks the calling thread's work. The
        # referee also finds other threads' work by the session's ID.
        spark.addTag(tag)
        _record_session(spark)
        if not _cleared:
            # Cached data lives on the shared server and outlives sessions.
            # Every graded run starts from an empty cache, as on a fresh
            # server, so one run's cache cannot change another's numbers.
            spark.catalog.clearCache()
            _cleared = True
    return spark


def _short_retries(spark: SparkSession) -> None:
    """Give up on an unreachable server after seconds, not the default ten
    minutes. After a server restart, the client releases its old executions
    in background threads that Python waits for at exit; with the default
    policy, a finished program then hung for minutes. Recovering from a
    restart is the program's job (a retry with a new session), not the
    client's."""
    try:
        from pyspark.sql.connect.client.retries import DefaultPolicy

        spark.client.set_retry_policies([DefaultPolicy(max_retries=4, max_backoff=2000)])
    except (ImportError, AttributeError, TypeError):
        pass


def _record_session(spark: SparkSession) -> None:
    directory = os.environ.get("QUEST_PHASE_DIR")
    sid = getattr(spark, "session_id", None) or getattr(spark.client, "_session_id", None)
    if directory and sid:
        with open(Path(directory) / "sessions", "a") as f:
            f.write(f"{sid}\n")


def _batch_session() -> SparkSession:
    """The application's own session, when quest submitted this program as a
    SparkApplication (Act 5): the driver runs it, so there is no server to
    connect to. Jobs carry the run's tag as SparkContext job tags."""
    spark = SparkSession.builder.getOrCreate()
    tag = os.environ.get("QUEST_TAG")
    if tag:
        spark.sparkContext.addJobTag(tag)
    return spark


def checkpoint(name: str) -> str:
    """A durable checkpoint location for a streaming query, fresh for each
    quest run: a directory on the node that outlives the server's pods.

    A checkpoint belongs to one query. Pass the same name to restart the same
    query where it stopped."""
    run = os.environ.get("QUEST_TAG", "scratch")
    return f"file:///var/spark-checkpoints/{run}/{name}"


def phase(name: str, timeout_s: float = 600) -> None:
    """Announce that the program reached phase name, and wait until quest
    has injected whatever failure belongs there. Outside quest, returns at once."""
    directory = os.environ.get("QUEST_PHASE_DIR")
    if not directory:
        return
    d = Path(directory)
    (d / f"{name}.reached").touch()
    deadline = time.monotonic() + timeout_s
    while not (d / f"{name}.go").exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"quest did not answer phase {name!r}")
        time.sleep(0.2)
    print(f"[phase {name}]", flush=True)
