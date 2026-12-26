"""L18-1 reference: a durable checkpoint and an idempotent sink (MERGE on event_id).

quest restarts the Spark Connect server once the query has committed its first
micro-batches (studio.phase("streaming")). Keep that call. Run it with
`quest check L18-1`.
"""

import time

from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import functions as F

import studio

TABLE = "finance.paid_events"
ATTEMPTS, PAUSE_S = 12, 10  # a new server takes about a minute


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
        # A replayed batch merges into rows it already wrote: a no-op. An event
        # has one day, and matching it too lets Iceberg skip the other days.
        batch.dropDuplicates(["event_id"]).createOrReplaceTempView("incoming")
        batch.sparkSession.sql(f"""
            MERGE INTO {TABLE} t USING incoming s
            ON t.event_id = s.event_id AND t.day = s.day
            WHEN NOT MATCHED THEN INSERT *
        """)

    return (
        purchases.writeStream.foreachBatch(write)
        .option("checkpointLocation", studio.checkpoint("paid_events"))
        .trigger(availableNow=True)
        .start()
    )


spark = studio.session()
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (event_id STRING, day DATE, amount_cents BIGINT)
    USING iceberg PARTITIONED BY (day)
""")
query = start(spark)
while query.isActive and (query.lastProgress or {}).get("batchId", -1) < 1:
    time.sleep(0.5)
studio.phase("streaming")

for attempt in range(1, ATTEMPTS + 1):
    try:
        if query is None:
            spark = studio.session()
            query = start(spark)
        query.awaitTermination()  # raises if the query failed
        break
    except AnalysisException:
        raise  # a wrong query fails the same way every time
    except PySparkException as e:  # the server went away, or is still starting
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
        query = None
        spark.stop()  # the next attempt opens its own session
        if attempt == ATTEMPTS:
            raise
        time.sleep(PAUSE_S)
print(f"{TABLE} is up to date")
spark.stop()
