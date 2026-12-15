import sys
sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark
from taxi_pipeline.silver import SILVER

spark = get_spark("check_silver")
silver = spark.read.parquet((SILVER / "yellow_trips").as_posix())

print("Number of days in silver:", silver.select("pickup_date").distinct().count())

print("\n=== Filter on the PARTITION column (pickup_date) ===")
by_day = silver.filter(F.col("pickup_date") == "2024-01-15")
by_day.explain()
print("Rows on Jan 15:", by_day.count())

print("\n=== Filter on a NORMAL column (pickup_zone_id) ===")
by_zone = silver.filter(F.col("pickup_zone_id") == 138)
by_zone.explain()

spark.stop()