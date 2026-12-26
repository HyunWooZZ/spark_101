"""L3-2 wrong variant: the retry appends, so the days are there twice."""

import time

from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import functions as F

import studio

TABLE = "finance.daily_revenue"
ATTEMPTS, PAUSE_S = 6, 15  # a new server takes about a minute


def run() -> None:
    spark = studio.session()
    try:
        paid = (
            spark.table("bronze.events")
            .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
            .dropDuplicates(["event_id"])
        )
        daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
            F.sum("amount_cents").alias("revenue_cents"),
            F.count("*").alias("purchases"),
        )
        spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (day DATE, revenue_cents BIGINT, purchases BIGINT)")
        daily.writeTo(TABLE).append()

        studio.phase("written")

        days = spark.table(TABLE).count()
        print(f"{TABLE}: {days} days")
    finally:
        spark.stop()  # every attempt has its own session


for attempt in range(1, ATTEMPTS + 1):
    try:
        run()
        break
    except AnalysisException:
        raise  # a wrong query or a missing table fails the same way every time
    except PySparkException as e:  # the server went away, or is still starting
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
        if attempt == ATTEMPTS:
            raise
        time.sleep(PAUSE_S)
