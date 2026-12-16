import sys
import time

sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark
from taxi_pipeline.gold import enrich_with_zones, read_zones
from taxi_pipeline.silver import SILVER

spark = get_spark("perf_cache")
spark.conf.set("spark.sql.shuffle.partitions", "8")

trips = spark.read.parquet((SILVER / "yellow_trips").as_posix())
enriched = enrich_with_zones(trips, read_zones(spark))
slim = enriched.select(
    "borough", "pickup_hour", "payment_type", "fare_amount", "tip_amount", "total_amount"
)


def queries(df):
    df.count()
    df.groupBy("borough").agg(F.sum("total_amount")).collect()
    (df.filter(F.col("payment_type") == 1)
       .groupBy("pickup_hour")
       .agg(F.avg(F.col("tip_amount") / F.col("fare_amount")))
       .collect())


def timed(label, fn, repeats=3):
    times = []
    for _ in range(repeats):
        t0 = time.time()
        fn()
        times.append(time.time() - t0)
    print(f"{label:12}: best {min(times):.2f}s | all {[round(t, 2) for t in times]}")


queries(slim)  # warm-up
timed("no cache", lambda: queries(slim))

slim.cache()
t0 = time.time()
slim.count()  # first action fills the cache
print(f"cache fill  : {time.time() - t0:.2f}s (one-time cost)")
timed("with cache", lambda: queries(slim))

slim.unpersist()
spark.stop()