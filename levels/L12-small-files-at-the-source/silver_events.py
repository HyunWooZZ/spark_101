"""L12-1: silver.events, every event once, partitioned by day, in few files.

`quest show L12-1` has the rules. Run it with `quest check L12-1`.
"""

import studio

spark = studio.session()

# TODO(L12-1): "48 tasks use every core, and 'none' skips a shuffle." How many
#              files does each day end up with?
spark.table("bronze.events").dropDuplicates(["event_id"]).repartition(48).createOrReplaceTempView("clean_events")

spark.sql("""
    CREATE OR REPLACE TABLE silver.events
    USING iceberg
    PARTITIONED BY (days(event_time))
    TBLPROPERTIES ('write.distribution-mode' = 'none')
    AS SELECT * FROM clean_events
""")
print("silver.events written")
spark.stop()
