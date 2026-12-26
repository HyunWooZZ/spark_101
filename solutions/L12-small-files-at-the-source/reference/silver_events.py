"""L12-1 reference: no repartition, hash distribution (the default): one writer per day.

`quest show L12-1` has the rules. Run it with `quest check L12-1`.
"""

import studio

spark = studio.session()

spark.table("bronze.events").dropDuplicates(["event_id"]).createOrReplaceTempView("clean_events")

spark.sql("""
    CREATE OR REPLACE TABLE silver.events
    USING iceberg
    PARTITIONED BY (days(event_time))
    AS SELECT * FROM clean_events
""")
print("silver.events written")
spark.stop()
