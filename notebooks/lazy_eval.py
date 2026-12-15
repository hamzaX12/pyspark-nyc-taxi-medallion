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
spark.sparkContext.setLogLevel("ERROR")  # hide the WARN noise

df = spark.read.parquet("data/raw/yellow_tripdata_2024-01.parquet")

# --- Transformations: lazy ---
t0 = time.time()
long_trips = (
    df.filter(F.col("trip_distance") > 10)
      .select("tpep_pickup_datetime", "PULocationID", "trip_distance", "fare_amount")
      .withColumn("fare_per_mile", F.col("fare_amount") / F.col("trip_distance"))
)
print(f"Transformations defined in {time.time() - t0:.3f} s")

# --- Action 1 ---
t0 = time.time()
n = long_trips.count()
print(f"count() = {n:,} rows in {time.time() - t0:.2f} s")

# --- Action 2 ---
t0 = time.time()
long_trips.show(5)
print(f"show() took {time.time() - t0:.2f} s")

spark.stop()