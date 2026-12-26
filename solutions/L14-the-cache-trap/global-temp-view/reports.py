"""L14-1 wrong variant: a global temp view, which dies with the server too."""

import time

from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import functions as F

import studio

ATTEMPTS, PAUSE_S = 8, 15  # a new server takes about a minute


spark = studio.session()  # the session in use; None when it is lost
paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .select("event_id", "event_time", "country", "amount_cents")
    .dropDuplicates(["event_id"])
    .cache()
)
paid.createOrReplaceGlobalTempView("paid")


def write(table, query):
    """Write one report, on a new session after a failure. createOrReplace
    makes a second run harmless."""
    global spark
    for attempt in range(1, ATTEMPTS + 1):
        try:
            spark = spark or studio.session()  # global: every session sees the view
            spark.sql(query).writeTo(table).createOrReplace()
            print(f"{table} written")
            return
        except AnalysisException:
            raise  # a wrong query or a missing view fails the same way every time
        except PySparkException as e:  # the server went away, or is still starting
            print(f"{table}, attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
            if spark:
                spark.stop()
            spark = None
            if attempt == ATTEMPTS:
                raise
            time.sleep(PAUSE_S)


try:
    write(
        "finance.daily_revenue",
        """
        SELECT to_date(event_time) AS day, sum(amount_cents) AS revenue_cents, count(*) AS purchases
        FROM global_temp.paid GROUP BY to_date(event_time)
        """,
    )
    studio.phase("first_report")
    write(
        "finance.country_revenue",
        """
        SELECT country, sum(amount_cents) AS revenue_cents, count(*) AS purchases
        FROM global_temp.paid GROUP BY country
        """,
    )
finally:
    if spark:
        spark.catalog.clearCache()  # the shared server's memory
        spark.stop()
