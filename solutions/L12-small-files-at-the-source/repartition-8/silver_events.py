"""L12-1 wrong variant: repartition(8) instead of 48 tasks, distribution still none.

`quest show L12-1` has the rules. Run it with `quest check L12-1`.
"""

import studio

spark = studio.session()

spark.table("bronze.events").dropDuplicates(["event_id"]).repartition(8).createOrReplaceTempView("clean_events")

spark.sql("""
    CREATE OR REPLACE TABLE silver.events
    USING iceberg
    PARTITIONED BY (days(event_time))
    TBLPROPERTIES ('write.distribution-mode' = 'none')
    AS SELECT * FROM clean_events
""")
print("silver.events written")
spark.stop()
