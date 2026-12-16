import sys
import time

sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark
from taxi_pipeline.silver import SILVER

spark = get_spark("perf_aqe")
spark.conf.set("spark.sql.shuffle.partitions", "200")  # the "bad" default
silver = spark.read.parquet((SILVER / "yellow_trips").as_posix())


def run():
    df = silver.groupBy("pickup_zone_id", "pickup_hour").agg(
        F.count("*").alias("trips"), F.sum("total_amount").alias("revenue")
    )
    df.write.format("noop").mode("overwrite").save()


for aqe in ("false", "true"):
    spark.conf.set("spark.sql.adaptive.enabled", aqe)
    run()  # warm-up
    times = []
    for _ in range(3):
        t0 = time.time()
        run()
        times.append(time.time() - t0)
    print(f"AQE={aqe:>5} | shuffle.partitions=200: best {min(times):.2f}s | all {[round(t, 2) for t in times]}")

spark.stop()