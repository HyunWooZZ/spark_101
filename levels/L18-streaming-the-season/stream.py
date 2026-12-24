"""L18-1: paid purchases, streamed exactly once across a server restart.

quest restarts the Spark Connect server once the query has committed its first
micro-batches (studio.phase("streaming")). Keep that call. Run it with
`quest check L18-1`.
"""

import os
import time

from pyspark.sql import functions as F

import studio

TABLE = "finance.paid_events"


def start(spark):
    """Start the streaming query on this session."""
    purchases = (
        spark.readStream.format("iceberg")
        .option("streaming-max-files-per-micro-batch", "2")
        .load("bronze.events")
        .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
        .select("event_id", F.to_date("event_time").alias("day"), "amount_cents")
    )

    def write(batch, batch_id):
        # Duplicates of an event arrive in the same batch.
        batch.dropDuplicates(["event_id"]).writeTo(TABLE).append()

    # TODO(L18-1): "/tmp on the server is fine for progress." Is it, after a
    #              restart? And what does a restarted query do with a batch that
    #              was already written?
    progress = f"file:///tmp/quest-progress/{os.environ.get('QUEST_TAG', 'scratch')}/paid_events"
    return (
        purchases.writeStream.foreachBatch(write)
        .option("checkpointLocation", progress)
        .trigger(availableNow=True)
        .start()
    )


spark = studio.session()
spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (event_id STRING, day DATE, amount_cents BIGINT)")
query = start(spark)
while query.isActive and (query.lastProgress or {}).get("batchId", -1) < 1:
    time.sleep(0.5)
studio.phase("streaming")

for attempt in range(1, 13):
    try:
        query.awaitTermination()
        if query.exception() is None:
            break
    except Exception as e:  # noqa: BLE001 - the server went away; start again
        print(f"attempt {attempt}: {type(e).__name__}: {str(e).splitlines()[0][:120]}")
    time.sleep(10)
    try:
        spark = studio.session()
        query = start(spark)
    except Exception as e:  # noqa: BLE001 - the server may still be starting
        print(f"restart failed: {type(e).__name__}")
print(f"{TABLE} is up to date")
