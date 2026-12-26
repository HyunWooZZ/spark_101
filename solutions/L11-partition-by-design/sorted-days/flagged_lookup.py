"""L11-1 wrong variant: partitioned by day, sorted by player within each day.

`quest show L11-1` has the rules. Run it with `quest check L11-1`.
"""

from pyspark.sql import functions as F

import studio

FLAGGED = ["p0001234", "p0007777", "p0015000"]

spark = studio.session()

spark.table("bronze.events").dropDuplicates(["event_id"]).createOrReplaceTempView("clean_events")

spark.sql("""
    CREATE OR REPLACE TABLE silver.events_by_player
    USING iceberg
    PARTITIONED BY (days(event_time))
    AS SELECT * FROM clean_events ORDER BY player_id
""")

flagged = (
    spark.table("silver.events_by_player")
    .filter(F.col("player_id").isin(FLAGGED))
    .groupBy("player_id")
    .agg(
        F.count("*").alias("events"),
        F.sum(
            F.when((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull(), F.col("amount_cents")).otherwise(0)
        ).alias("spent_cents"),
    )
)
flagged.writeTo("trust.flagged_activity").createOrReplace()
print("silver.events_by_player and trust.flagged_activity written")
spark.stop()
