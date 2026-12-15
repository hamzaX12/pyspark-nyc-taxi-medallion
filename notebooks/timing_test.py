import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("taxi-medallion")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/raw/yellow_tripdata_2024-01.parquet")


def build():
    return (
        df.filter(F.col("trip_distance") > 10)
          .select("PULocationID", "trip_distance", "fare_amount")
          .withColumn("fare_per_mile", F.col("fare_amount") / F.col("trip_distance"))
    )


def timed(label, fn):
    t0 = time.time()
    result = fn()
    print(f"{label}: {time.time() - t0:.3f} s")
    return result


timed("Definition #1", build)
long_trips = timed("Definition #2", build)
timed("count #1", long_trips.count)
timed("count #2", long_trips.count)
timed("show 5 rows", lambda: long_trips.show(5))
timed("average (needs ALL rows)", lambda: long_trips.agg(F.avg("fare_per_mile")).show())

spark.stop()