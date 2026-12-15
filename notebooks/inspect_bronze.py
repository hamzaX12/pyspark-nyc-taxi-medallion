import sys
sys.path.insert(0, "src")

from pyspark.sql import functions as F
from taxi_pipeline.bronze import get_spark, BRONZE

spark = get_spark("inspect")
df = spark.read.parquet((BRONZE / "yellow_trips").as_posix())

print("Input files:", len(df.inputFiles()))
print("Partitions:", df.rdd.getNumPartitions())

(df.groupBy(F.spark_partition_id().alias("partition_id"))
   .count()
   .orderBy("partition_id")
   .show())

spark.stop()