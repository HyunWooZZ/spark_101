"""L19-1 reference: compact, expire, rewrite manifests. Another team's ingest, then your maintenance of the table it writes.

The SLA (`quest show L19-1`) has the rules. Run it with `quest check L19-1`.
"""

from datetime import datetime, timezone

from pyspark.sql import functions as F

import studio

TABLE = "silver.events_live"

spark = studio.session()

# --- The ingest: another team's job. Leave it as it is. ---------------------
spark.sql(f"""
    CREATE OR REPLACE TABLE {TABLE} (
        event_id STRING, player_id STRING, event_type STRING, event_time TIMESTAMP,
        amount_cents BIGINT, item_id STRING, country STRING)
    USING iceberg PARTITIONED BY (days(event_time))
    TBLPROPERTIES ('write.distribution-mode' = 'none')
""")
events = spark.table("bronze.events").dropDuplicates(["event_id"]).withColumn("day", F.to_date("event_time"))
for day in [r.day for r in events.select("day").distinct().orderBy("day").collect()]:
    events.filter(F.col("day") == day).drop("day").repartition(3).writeTo(TABLE).append()
print(f"{TABLE}: ingest done")

# --- Maintenance: yours. ---------------------------------------------------
spark.sql(f"CALL lake.system.rewrite_data_files(table => '{TABLE}', options => map('min-input-files', '2'))")
now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
spark.sql(f"CALL lake.system.expire_snapshots(table => '{TABLE}', older_than => TIMESTAMP '{now}', retain_last => 1)")
spark.sql(f"CALL lake.system.rewrite_manifests(table => '{TABLE}')")
spark.sql(f"CALL lake.system.expire_snapshots(table => '{TABLE}', older_than => TIMESTAMP '{now}', retain_last => 1)")
print(f"{TABLE}: compacted and expired")
