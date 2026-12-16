import sys
import time

sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark
from taxi_pipeline.silver import SILVER

spark = get_spark("perf_shuffle")
spark.conf.set("spark.sql.adaptive.enabled", "false")  # AQE would hide the effect

silver = spark.read.parquet((SILVER / "yellow_trips").as_posix())


def job():
    return silver.groupBy("pickup_zone_id", "pickup_hour").agg(
        F.count("*").alias("trips"), F.sum("total_amount").alias("revenue")
    )


def run(df):
    df.write.format("noop").mode("overwrite").save()  # runs the job, writes nothing


run(job())  # warm-up so the first measurement isn't unfair

for n in (200, 8, 2):
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    df = job()
    times = []
    for _ in range(3):
        t0 = time.time()
        run(df)
        times.append(time.time() - t0)
    print(f"shuffle.partitions={n:>3}: best {min(times):.2f}s | all {[round(t, 2) for t in times]}")

spark.stop()