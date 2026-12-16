import shutil
import sys
import time

sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import ROOT, get_spark
from taxi_pipeline.silver import SILVER

spark = get_spark("perf_files")
spark.conf.set("spark.sql.shuffle.partitions", "8")

TMP = ROOT / "data" / "tmp_perf"
shutil.rmtree(TMP, ignore_errors=True)

# Start from 8 mixed partitions, like a typical upstream output
base = spark.read.parquet((SILVER / "yellow_trips").as_posix()).repartition(8)

variants = {
    "A_naive": lambda df: df,
    "B_repartition_by_key": lambda df: df.repartition("pickup_date"),
    "C_coalesce_1": lambda df: df.coalesce(1),
}


def best(fn, n=3):
    times = []
    for _ in range(n):
        t0 = time.time()
        fn()
        times.append(time.time() - t0)
    return min(times)


for name, prepare in variants.items():
    path = TMP / name
    t0 = time.time()
    prepare(base).write.mode("overwrite").partitionBy("pickup_date").parquet(path.as_posix())
    write_s = time.time() - t0

    files = list(path.rglob("*.parquet"))
    size_mb = sum(f.stat().st_size for f in files) / 1e6

    df = spark.read.parquet(path.as_posix())
    full_s = best(lambda: df.agg(F.sum("total_amount")).collect())
    day_s = best(lambda: df.filter(F.col("pickup_date") == "2024-01-15").count())

    print(f"{name:22} files={len(files):>4} size={size_mb:6.1f}MB | write={write_s:5.2f}s "
          f"| full scan={full_s:5.2f}s | one day={day_s:5.2f}s")

spark.stop()
shutil.rmtree(TMP, ignore_errors=True)  # clean up the experiment output