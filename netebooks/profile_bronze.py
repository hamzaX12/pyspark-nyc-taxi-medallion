import sys
sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark, BRONZE

spark = get_spark("profile")
df = spark.read.parquet((BRONZE / "yellow_trips").as_posix())

duration_min = (
    F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
) / 60

rules = {
    "dropoff_not_after_pickup": duration_min <= 0,
    "duration_over_6h": duration_min > 360,
    "pickup_outside_jan_2024": (F.col("tpep_pickup_datetime") < "2024-01-01")
                               | (F.col("tpep_pickup_datetime") >= "2024-02-01"),
    "passenger_null_or_zero": F.col("passenger_count").isNull() | (F.col("passenger_count") == 0),
    "distance_not_positive": F.col("trip_distance") <= 0,
    "fare_not_positive": F.col("fare_amount") <= 0,
    "total_not_positive": F.col("total_amount") <= 0,
    "zone_id_null": F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(),
}

aggs = [F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, cond in rules.items()]
row = df.agg(F.count("*").alias("total"), *aggs).collect()[0].asDict()

total = row.pop("total")
print(f"total rows: {total:,}")
for name, n in row.items():
    print(f"{name:28} {n:>10,}  {n / total:7.2%}")

spark.stop()