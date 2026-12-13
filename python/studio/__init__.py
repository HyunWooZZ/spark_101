"""Partition Studio's helpers for learner programs.

quest runs your program with SPARK_REMOTE (the lab's Spark Connect server),
QUEST_TAG (a tag for this run), and QUEST_PHASE_DIR (where phases are
announced) in its environment.

- session() connects to the server and tags every operation of the run, so
  the referee can find what your program did in Spark's event log.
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
    remote = os.environ.get("SPARK_REMOTE", DEFAULT_REMOTE)
    spark = SparkSession.builder.remote(remote).create()
    tag = os.environ.get("QUEST_TAG")
    if tag:
        spark.addTag(tag)
        if not _cleared:
            # Cached data lives on the shared server and outlives sessions.
            # Every graded run starts from an empty cache, as on a fresh
            # server, so one run's cache cannot change another's numbers.
            spark.catalog.clearCache()
            _cleared = True
    return spark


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
