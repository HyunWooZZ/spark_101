"""L5-1: print the formatted plans of three queries. Predict first (NOTES.md).

Run: uv run python levels/L5-read-the-plan/explain_me.py
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
events = spark.table("bronze.events")
players = spark.table("bronze.players")

queries = {
    "1. events per type": events.groupBy("event_type").count(),
    "2. distinct players per country, sorted": events.select("country", "player_id")
    .distinct()
    .groupBy("country")
    .count()
    .orderBy("country"),
    "3. purchases per tier": events.filter("event_type = 'purchase'")
    .join(players, "player_id")
    .groupBy("tier")
    .count(),
}

for name, df in queries.items():
    print(f"\n========== {name} ==========")
    df.explain("formatted")
