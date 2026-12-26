"""L20-1 reference: every step runs on a freshly prepared session and retries;
the clean events live in a table, not on executors; the window is by player and
day; AQE splits the skewed join; revenue is aggregated on the server; and the
exploration is interrupted by its tag, however the job ends."""

import threading
import time

from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import Window
from pyspark.sql import functions as F

import studio

CLEAN = "silver.raid_events"
ATTEMPTS, PAUSE_S = 12, 15  # a new server takes about a minute


def connect():
    """A session with everything a step needs: the platform rules, and a
    skew-join threshold sized for this data."""
    spark = studio.session()
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256k")
    return spark


def step(name, fn):
    """Run fn(spark) until it succeeds, each time on a new session. Every step
    writes with createOrReplace, so running it twice is harmless."""
    for attempt in range(1, ATTEMPTS + 1):
        spark = None
        try:
            spark = connect()
            fn(spark)
            print(f"{name} done")
            return
        except AnalysisException:
            raise  # a wrong query or a missing table fails the same way every time
        except PySparkException as e:  # the server or its executors went away
            print(f"{name}, attempt {attempt} failed: {type(e).__name__}: {str(e)[:200]}")
            if attempt == ATTEMPTS:
                raise
            time.sleep(PAUSE_S)
        finally:
            if spark:
                spark.stop()  # the next attempt or step opens its own


def explore(spark):
    """An analyst's what-if, started beside the job."""
    spark.addTag("exploration")  # tags are per thread
    try:
        print("exploration:", spark.range(0, 10**12, 1, 10_000).select(F.sum(F.col("id") % 7)).collect()[0][0])
    except PySparkException as e:  # interrupted, or its server went away
        print(f"exploration stopped: {type(e).__name__}")


def clean(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS silver")
    spark.table("bronze.events").dropDuplicates(["event_id"]).writeTo(CLEAN).createOrReplace()


def revenue(spark):
    paid = spark.table(CLEAN).filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    paid.groupBy(F.to_date("event_time").alias("day")).agg(
        F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("purchases")
    ).writeTo("finance.daily_revenue").createOrReplace()


def breaks(spark):
    by_player_day = Window.partitionBy("player_id", "day").orderBy("event_time")
    gaps = (
        spark.table(CLEAN)
        .select("player_id", "event_time", F.to_date("event_time").alias("day"))
        .withColumn("prev_time", F.lag("event_time").over(by_player_day))
        .filter(F.col("prev_time").isNotNull())
        .withColumn("gap_s", F.floor((F.unix_micros("event_time") - F.unix_micros("prev_time")) / 1_000_000))
    )
    gaps.groupBy("player_id").agg(F.max("gap_s").cast("long").alias("longest_break_s")).writeTo(
        "liveops.longest_breaks"
    ).createOrReplace()


def regular_days(spark):
    events = spark.table(CLEAN)
    events.groupBy("player_id").agg(F.count("*").alias("season_events")).writeTo(
        "liveops.player_totals"
    ).createOrReplace()
    regulars = spark.table("liveops.player_totals").filter(F.col("season_events") >= 30)
    events.join(regulars, "player_id").groupBy(F.to_date("event_time").alias("day")).agg(
        F.count("*").alias("events")
    ).writeTo("liveops.regular_days").createOrReplace()


try:
    explorer_session = connect()
    explorer = threading.Thread(target=explore, args=(explorer_session,), daemon=True)
    explorer.start()
    try:
        step("clean events", clean)
        step("finance.daily_revenue", revenue)
    finally:
        # Before the restart takes its session away, and also when a step fails.
        try:
            explorer_session.interruptTag("exploration")
        except PySparkException as e:
            print(f"the exploration's session is gone, and its query with it: {type(e).__name__}")
        explorer.join(timeout=60)
        explorer_session.stop()
    studio.phase("revenue_written")

    step("liveops.longest_breaks", breaks)
    studio.phase("breaks_written")

    step("liveops.regular_days", regular_days)
finally:
    # Nobody else reads the clean events, whether the job finished or not.
    step("clean up", lambda spark: spark.sql(f"DROP TABLE IF EXISTS {CLEAN}"))
