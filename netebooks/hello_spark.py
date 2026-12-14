from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("taxi-medallion")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")  # default is 200: too many for one laptop
    .getOrCreate()
)

print("Spark version:", spark.version)
print("Default parallelism (cores):", spark.sparkContext.defaultParallelism)

df = spark.read.parquet("data/raw/yellow_tripdata_2024-01.parquet")
print("Number of columns:", len(df.columns))
df.printSchema()

spark.stop()