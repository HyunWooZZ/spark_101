"""L20-1 reference: every step retries on a freshly prepared session; lineage
cut into a table; the window by player and day; AQE splits the skewed join;
revenue aggregated on the server; the exploration interrupted by its tag."""

import threading
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

import studio

CLEAN = "silver.raid_events"


def prepare(spark):
    """Everything a session needs: the platform rules, and skew-join
    thresholds sized for this data."""
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256k")
    return spark


state = {"spark": prepare(studio.session())}


def step(name, fn):
    """Run fn(spark) until it succeeds, with a new prepared session after a failure.
    Every step writes with createOrReplace, so running it twice is harmless."""
    for attempt in range(1, 13):
        try:
            fn(state["spark"])
            print(f"{name} done")
            return
        except Exception as e:  # noqa: BLE001
            print(f"{name}, attempt {attempt}: {type(e).__name__}: {str(e).splitlines()[0][:120]}")
            time.sleep(15)
            try:
                state["spark"] = prepare(studio.session())
            except Exception:  # noqa: BLE001
                pass
    raise SystemExit(f"{name} failed")


explorer_session = state["spark"]


def explore():
    explorer_session.addTag("exploration")
    try:
        print("exploration:", explorer_session.range(0, 10**12, 1, 10_000).select(F.sum(F.col("id") % 7)).collect()[0][0])
    except Exception as e:  # noqa: BLE001
        print(f"exploration stopped: {type(e).__name__}")


explorer = threading.Thread(target=explore, daemon=True)
explorer.start()

# Lineage cut into a table: it survives executors and servers.
def clean(s):
    s.sql("CREATE NAMESPACE IF NOT EXISTS silver")
    s.table("bronze.events").dropDuplicates(["event_id"]).writeTo(CLEAN).createOrReplace()


step("clean events", clean)


def revenue(s):
    paid = s.table(CLEAN).filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    paid.groupBy(F.to_date("event_time").alias("day")).agg(
        F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("purchases")
    ).writeTo("finance.daily_revenue").createOrReplace()


step("finance.daily_revenue", revenue)
# The exploration ran on the old session; stop it before the restart drops it.
try:
    explorer_session.interruptTag("exploration")
except Exception:  # noqa: BLE001
    pass
explorer.join(timeout=60)
studio.phase("revenue_written")


def breaks(s):
    with_day = s.table(CLEAN).select("player_id", "event_time", F.to_date("event_time").alias("day"))
    w = Window.partitionBy("player_id", "day").orderBy("event_time")
    gaps = (
        with_day.withColumn("prev_time", F.lag("event_time").over(w))
        .filter(F.col("prev_time").isNotNull())
        .withColumn("gap_s", F.floor((F.unix_micros("event_time") - F.unix_micros("prev_time")) / 1_000_000))
    )
    gaps.groupBy("player_id").agg(F.max("gap_s").cast("long").alias("longest_break_s")).writeTo(
        "liveops.longest_breaks"
    ).createOrReplace()


step("liveops.longest_breaks", breaks)
studio.phase("breaks_written")


def regular_days(s):
    events = s.table(CLEAN)
    events.groupBy("player_id").agg(F.count("*").alias("season_events")).writeTo(
        "liveops.player_totals"
    ).createOrReplace()
    regulars = s.table("liveops.player_totals").filter(F.col("season_events") >= 30)
    events.join(regulars, "player_id").groupBy(F.to_date("event_time").alias("day")).agg(
        F.count("*").alias("events")
    ).writeTo("liveops.regular_days").createOrReplace()


step("liveops.regular_days", regular_days)
