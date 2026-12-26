"""L14-1: two finance reports from one cached view, across a server restart.

quest restarts the Spark Connect server right after studio.phase("first_report").
Keep that call where it is. Run it with `quest check L14-1`.
"""

import time

from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import functions as F

import studio

ATTEMPTS, PAUSE_S = 8, 15  # a new server takes about a minute

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .select("event_id", "event_time", "country", "amount_cents")
    .dropDuplicates(["event_id"])
)
paid.cache()
paid.createOrReplaceTempView("paid")

# Not in a retry, on purpose: what happens to the job if the server goes away here?
spark.sql("""
    SELECT to_date(event_time) AS day, sum(amount_cents) AS revenue_cents, count(*) AS purchases
    FROM paid GROUP BY to_date(event_time)
""").writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")

studio.phase("first_report")

# TODO(L14-1): the retry gets a new session after the restart. What does the new
#              session know about "paid"?
for attempt in range(1, ATTEMPTS + 1):
    try:
        spark = spark or studio.session()
        spark.sql("""
            SELECT country, sum(amount_cents) AS revenue_cents, count(*) AS purchases
            FROM paid GROUP BY country
        """).writeTo("finance.country_revenue").createOrReplace()
        print("finance.country_revenue written")
        break
    except AnalysisException:
        raise  # a wrong query or a missing view fails the same way every time
    except PySparkException as e:  # the server went away, or is still starting
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
        if spark:
            spark.stop()
        spark = None
        if attempt == ATTEMPTS:
            raise
        time.sleep(PAUSE_S)
spark.stop()
