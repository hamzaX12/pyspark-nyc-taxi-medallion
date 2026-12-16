from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from taxi_pipeline.config import BRONZE, MAX_TRIP_MINUTES, QUARANTINE, SILVER
from taxi_pipeline.utils import get_logger, get_spark

log = get_logger(__name__)
MONEY = "decimal(10,2)"

def get_rules() -> dict:
    return {
        "null_timestamp": F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(),
        "dropoff_not_after_pickup": F.col("trip_duration_min") <= 0,
        "duration_over_6h": F.col("trip_duration_min") > MAX_TRIP_MINUTES,
        "pickup_outside_period": (F.col("pickup_ts") < "2024-01-01") | (F.col("pickup_ts") >= "2024-02-01"),
        "distance_not_positive": F.col("trip_distance") <= 0,
        "fare_not_positive": F.col("fare_amount") <= 0,
        "total_not_positive": F.col("total_amount") <= 0,
        "zone_id_null": F.col("pickup_zone_id").isNull() | F.col("dropoff_zone_id").isNull(),
    }


def rename_and_type(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").alias("pickup_ts"),
        F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
        F.nullif(F.col("passenger_count"), F.lit(0)).cast("int").alias("passenger_count"),
        F.col("trip_distance"),
        F.col("RatecodeID").cast("int").alias("ratecode_id"),
        F.col("store_and_fwd_flag"),
        F.col("PULocationID").alias("pickup_zone_id"),
        F.col("DOLocationID").alias("dropoff_zone_id"),
        F.col("payment_type").cast("int"),
        F.col("fare_amount").cast(MONEY),
        F.col("extra").cast(MONEY),
        F.col("mta_tax").cast(MONEY),
        F.col("tip_amount").cast(MONEY),
        F.col("tolls_amount").cast(MONEY),
        F.col("improvement_surcharge").cast(MONEY),
        F.col("total_amount").cast(MONEY),
        F.col("congestion_surcharge").cast(MONEY),
        F.col("Airport_fee").cast(MONEY).alias("airport_fee"),
        "_ingestion_ts",
        "_source_file",
    )


def add_derived(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("trip_duration_min",
                      (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60)
          .withColumn("pickup_date", F.to_date("pickup_ts"))
          .withColumn("pickup_hour", F.hour("pickup_ts"))
    )


def flag_quality(df: DataFrame) -> DataFrame:
    """Add reject_reasons: the list of rule names the row fails (empty list = valid)."""
    checks = [F.when(cond, F.lit(name)) for name, cond in get_rules().items()]
    return df.withColumn("reject_reasons", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def split_valid_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = flag_quality(df)
    valid = flagged.filter(F.size("reject_reasons") == 0).drop("reject_reasons")
    rejected = (flagged.filter(F.size("reject_reasons") > 0)
                       .withColumn("reject_reasons", F.concat_ws(",", "reject_reasons")))
    return valid, rejected


def main() -> None:
    spark = get_spark("silver")

    bronze = spark.read.parquet((BRONZE / "yellow_trips").as_posix())
    valid, rejected = split_valid_rejected(add_derived(rename_and_type(bronze)))

    (valid.repartition("pickup_date")
          .write.mode("overwrite")
          .partitionBy("pickup_date")
          .parquet((SILVER / "yellow_trips").as_posix()))

    rejected.write.mode("overwrite").parquet((QUARANTINE / "yellow_trips_rejected").as_posix())

    # Reconciliation: every bronze row must end up in exactly one place
    n_bronze = bronze.count()
    n_valid = spark.read.parquet((SILVER / "yellow_trips").as_posix()).count()
    n_rejected = spark.read.parquet((QUARANTINE / "yellow_trips_rejected").as_posix()).count()
    log.info("bronze: %s | silver: %s | quarantine: %s", f"{n_bronze:,}", f"{n_valid:,}", f"{n_rejected:,}")
    if n_bronze != n_valid + n_rejected:
        raise RuntimeError("Reconciliation failed: rows were lost or duplicated")
    spark.stop()


if __name__ == "__main__":
    main()