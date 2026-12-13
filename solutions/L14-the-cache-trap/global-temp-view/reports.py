"""L14-1 wrong variant: a global temp view, which dies with the server too.

quest restarts the Spark Connect server right after studio.phase("first_report").
Keep that call where it is. Run it with `quest check L14-1`.
"""

import time

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
paid.cache()
paid.createOrReplaceGlobalTempView("paid")

spark.sql("""
    SELECT to_date(event_time) AS day, sum(amount_cents) AS revenue_cents, count(*) AS purchases
    FROM global_temp.paid GROUP BY to_date(event_time)
""").writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")

studio.phase("first_report")

for attempt in range(1, 9):
    try:
        spark.sql("""
            SELECT country, sum(amount_cents) AS revenue_cents, count(*) AS purchases
            FROM global_temp.paid GROUP BY country
        """).writeTo("finance.country_revenue").createOrReplace()
        print("finance.country_revenue written")
        break
    except Exception as e:  # noqa: BLE001 - any failure is worth a retry here
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e).splitlines()[0][:160]}")
        time.sleep(15)
        try:
            spark = studio.session()
        except Exception:  # noqa: BLE001 - the server may still be starting
            pass
else:
    raise SystemExit("finance.country_revenue was not written")
