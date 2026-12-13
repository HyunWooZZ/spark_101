"""L14-1 reference: set the session up again on every new session."""

import time

from pyspark.sql import functions as F

import studio


def prepare(spark):
    """Everything this job needs on a session: the view, and its cache."""
    paid = (
        spark.table("bronze.events")
        .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
        .dropDuplicates(["event_id"])
    )
    paid.cache()
    paid.createOrReplaceTempView("paid")
    return spark


spark = prepare(studio.session())

spark.sql("""
    SELECT to_date(event_time) AS day, sum(amount_cents) AS revenue_cents, count(*) AS purchases
    FROM paid GROUP BY to_date(event_time)
""").writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")

studio.phase("first_report")

for attempt in range(1, 9):
    try:
        spark.sql("""
            SELECT country, sum(amount_cents) AS revenue_cents, count(*) AS purchases
            FROM paid GROUP BY country
        """).writeTo("finance.country_revenue").createOrReplace()
        print("finance.country_revenue written")
        break
    except Exception as e:  # noqa: BLE001
        print(f"attempt {attempt} failed: {type(e).__name__}: {str(e).splitlines()[0][:160]}")
        time.sleep(15)
        try:
            spark = prepare(studio.session())
        except Exception:  # noqa: BLE001
            pass
else:
    raise SystemExit("finance.country_revenue was not written")
