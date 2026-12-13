"""Partition Studio's helpers for learner programs.

quest runs your program with SPARK_REMOTE (the lab's Spark Connect server)
and QUEST_TAG (a tag for this run) in its environment. Get your session from
session(): it connects to the server and tags every operation of the run, so
the referee can find what your program did in Spark's event log.
"""

import os

from pyspark.sql import SparkSession

DEFAULT_REMOTE = "sc://localhost:30152"


def session() -> SparkSession:
    """A Spark Connect session to the lab's server, tagged for this run."""
    remote = os.environ.get("SPARK_REMOTE", DEFAULT_REMOTE)
    spark = SparkSession.builder.remote(remote).getOrCreate()
    tag = os.environ.get("QUEST_TAG")
    if tag:
        spark.addTag(tag)
    return spark
