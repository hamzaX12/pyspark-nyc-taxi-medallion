from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from taxi_pipeline.bronze import BRONZE, ROOT, get_spark
from taxi_pipeline.silver import SILVER

GOLD = ROOT / "data" / "gold"


def read_zones(spark: SparkSession) -> DataFrame:
    return spark.read.parquet((BRONZE / "taxi_zones").as_posix()).select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone_name"),
        F.col("service_zone"),
    )


def enrich_with_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Left join so no trip is lost. zones has ~265 rows, so we broadcast it."""
    return (
        trips.join(F.broadcast(zones), trips["pickup_zone_id"] == zones["zone_id"], "left")
             .drop("zone_id")
    )


def zone_hourly_demand(df: DataFrame) -> DataFrame:
    is_card = F.col("payment_type") == 1
    tip_pct = (F.col("tip_amount") / F.col("fare_amount")).cast("double")
    return df.groupBy(
        "pickup_date", "pickup_hour", "pickup_zone_id", "borough", "zone_name"
    ).agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
        F.round(F.avg(F.when(is_card, tip_pct)) * 100, 2).alias("avg_tip_pct_card"),
    )


def main() -> None:
    spark = get_spark("gold")

    trips = spark.read.parquet((SILVER / "yellow_trips").as_posix())
    enriched = enrich_with_zones(trips, read_zones(spark))

    print("=== Join plan ===")
    enriched.explain()

    n_trips, n_enriched = trips.count(), enriched.count()
    print(f"trips: {n_trips:,} | after join: {n_enriched:,} | same count: {n_trips == n_enriched}")

    demand = zone_hourly_demand(enriched)
    # Small output (~100k rows): one file is easier for Power BI to read
    demand.coalesce(1).write.mode("overwrite").parquet((GOLD / "zone_hourly_demand").as_posix())

    out = spark.read.parquet((GOLD / "zone_hourly_demand").as_posix())
    print(f"gold rows: {out.count():,}")
    out.orderBy(F.desc("trips")).show(10, truncate=False)
    top = top_zones_by_hour(out)
    top.coalesce(1).write.mode("overwrite").parquet((GOLD / "top_zones_by_hour").as_posix())
    top.filter(F.col("pickup_hour") == 18).show(truncate=False)

    trend = daily_revenue_trend(out)
    trend.explain()
    trend.coalesce(1).write.mode("overwrite").parquet((GOLD / "daily_revenue_trend").as_posix())
    trend.show(10, truncate=False)
    spark.stop()

def top_zones_by_hour(demand: DataFrame, n: int = 5) -> DataFrame:
    per_hour_zone = demand.groupBy(
        "pickup_hour", "pickup_zone_id", "borough", "zone_name"
    ).agg(
        F.sum("trips").alias("trips"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
    )
    w = Window.partitionBy("pickup_hour").orderBy(F.desc("trips"))
    return (
        per_hour_zone.withColumn("rank_in_hour", F.rank().over(w))
        .filter(F.col("rank_in_hour") <= n)
        .orderBy("pickup_hour", "rank_in_hour")
    )


def daily_revenue_trend(demand: DataFrame) -> DataFrame:
    daily = demand.groupBy("pickup_date").agg(
        F.sum("trips").alias("trips"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
    )
    w = Window.orderBy("pickup_date")
    w7 = w.rowsBetween(-6, 0)  # this day + the 6 previous days
    return (
        daily.withColumn("revenue_prev_day", F.lag("revenue").over(w))
        .withColumn(
            "revenue_change_pct",
            F.round((F.col("revenue") / F.col("revenue_prev_day") - 1) * 100, 2),
        )
        .withColumn("revenue_7d_avg", F.round(F.avg("revenue").over(w7), 2))
        .orderBy("pickup_date")
    )


if __name__ == "__main__":
    main()