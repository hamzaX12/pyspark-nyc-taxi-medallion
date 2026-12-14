from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
BRONZE = ROOT / "data" / "bronze"


def get_spark(app_name: str = "taxi-medallion") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def add_metadata(df: DataFrame) -> DataFrame:
    """Bronze rule: no cleaning, only add lineage columns."""
    return (
        df.withColumn("_ingestion_ts", F.current_timestamp())
          .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def ingest_trips(spark: SparkSession) -> DataFrame:
    path = (RAW / "yellow_tripdata_2024-01.parquet").as_posix()
    return add_metadata(spark.read.parquet(path))


def ingest_zones(spark: SparkSession) -> DataFrame:
    path = (RAW / "taxi_zone_lookup.csv").as_posix()
    df = spark.read.csv(path, header=True, inferSchema=True)
    return add_metadata(df)


def main() -> None:
    spark = get_spark("bronze")

    trips = ingest_trips(spark)
    trips.write.mode("overwrite").parquet((BRONZE / "yellow_trips").as_posix())

    zones = ingest_zones(spark)
    zones.write.mode("overwrite").parquet((BRONZE / "taxi_zones").as_posix())

    # Verification: bronze must contain exactly what raw contained
    raw_count = spark.read.parquet((RAW / "yellow_tripdata_2024-01.parquet").as_posix()).count()
    bronze_count = spark.read.parquet((BRONZE / "yellow_trips").as_posix()).count()
    print(f"raw rows: {raw_count:,} | bronze rows: {bronze_count:,} | match: {raw_count == bronze_count}")

    spark.read.parquet((BRONZE / "taxi_zones").as_posix()).show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()