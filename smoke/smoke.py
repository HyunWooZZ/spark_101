"""Smoke-tests the lab through Spark Connect, the way learner programs reach it.

Writes an Iceberg table into the lake, reads it back, and checks the answer.
Run by scripts/lab-smoke.sh: uv run python smoke/smoke.py [write|read]
"""

import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.connect.client.retries import DefaultPolicy

REMOTE = "sc://localhost:30152"
TABLE = "lake.smoke.events"
ROWS = 1000


def main(mode: str) -> None:
    spark = SparkSession.builder.remote(REMOTE).getOrCreate()
    try:
        # As in studio: when the server goes away, fail in seconds.
        spark.client.set_retry_policies([DefaultPolicy(max_retries=4, max_backoff=2000)])
        check(spark, mode)
    finally:
        spark.stop()


def check(spark: SparkSession, mode: str) -> None:
    # quest tags every operation of a quest so the referee can find it in a
    # shared server's event log; the smoke test checks the tag arrives.
    spark.addTag("smoke")
    print(f"Spark {spark.version} via {REMOTE}, session {spark.session_id}")

    if mode == "write":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
        (
            spark.range(ROWS)
            .select(
                F.col("id").alias("event_id"),
                (F.col("id") % 50).alias("player_id"),
                F.col("id").alias("amount"),
            )
            .writeTo(TABLE)
            .createOrReplace()
        )

    row = spark.table(TABLE).agg(
        F.count("*").alias("rows"),
        F.sum("amount").alias("total"),
        F.countDistinct("player_id").alias("players"),
    ).first()
    want = (ROWS, ROWS * (ROWS - 1) // 2, 50)
    got = (row["rows"], row["total"], row["players"])
    if got != want:
        sys.exit(f"{TABLE}: got (rows, total, players) = {got}, want {want}")
    print(f"✅ {TABLE}: {got[0]} rows, total {got[1]}, {got[2]} players")

    # A shuffle and a join, so the event log (the referee's test data) has
    # exchanges, a join operator, and shuffle metrics.
    events = spark.table(TABLE)
    per_player = events.groupBy("player_id").agg(F.sum("amount").alias("spent"))
    top = per_player.join(events.select("player_id").distinct(), "player_id").orderBy(F.desc("spent")).first()
    if top["player_id"] != 49:
        sys.exit(f"top spender: got player {top['player_id']}, want 49")
    print(f"✅ shuffle and join: top spender is player {top['player_id']}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "write")
