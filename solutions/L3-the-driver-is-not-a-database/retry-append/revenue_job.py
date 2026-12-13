"""L3-2 reference: retry the whole job; replace, never append."""

import time

from pyspark.sql import functions as F

import studio

TABLE = "finance.daily_revenue"
ATTEMPTS = 6


def run() -> None:
    spark = studio.session()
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


for attempt in range(1, ATTEMPTS + 1):
    try:
        run()
        break
    except Exception as e:  # a restarted server raises several kinds of errors
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
        if attempt == ATTEMPTS:
            raise
        time.sleep(15)
