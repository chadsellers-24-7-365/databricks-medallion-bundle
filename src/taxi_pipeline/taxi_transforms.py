"""Pure PySpark transformations for the taxi medallion pipeline.

Nothing here depends on the pipeline runtime, so every function can be
unit-tested with a local SparkSession.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Rows that fail any rule are dropped from silver.
SILVER_EXPECTATIONS = {
    "pickup_time_present": "pickup_at IS NOT NULL",
    "positive_distance": "trip_distance_miles > 0",
    "non_negative_fare": "fare_amount >= 0",
    "plausible_duration": "trip_minutes BETWEEN 1 AND 360",
}


def add_ingest_metadata(df: DataFrame) -> DataFrame:
    """Bronze: keep the source as-is and record when each row arrived."""
    return df.withColumn("_ingested_at", F.current_timestamp())


def clean_trips(df: DataFrame) -> DataFrame:
    """Silver: typed, consistently named columns plus derived trip fields."""
    pickup = F.col("tpep_pickup_datetime").cast("timestamp")
    dropoff = F.col("tpep_dropoff_datetime").cast("timestamp")
    minutes = (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60
    return df.select(
        pickup.alias("pickup_at"),
        dropoff.alias("dropoff_at"),
        F.to_date(pickup).alias("pickup_date"),
        F.col("pickup_zip").cast("int").alias("pickup_zip"),
        F.col("dropoff_zip").cast("int").alias("dropoff_zip"),
        F.col("trip_distance").cast("double").alias("trip_distance_miles"),
        F.col("fare_amount").cast("decimal(10,2)").alias("fare_amount"),
        F.round(minutes, 1).alias("trip_minutes"),
        F.col("_ingested_at"),
    )


def passes_expectations(rules: dict[str, str]) -> Column:
    """True when a row satisfies every rule; NULL results count as failures."""
    return F.coalesce(F.expr(" AND ".join(f"({rule})" for rule in rules.values())), F.lit(False))


def daily_zip_summary(df: DataFrame) -> DataFrame:
    """Gold: daily trip volume, revenue and averages by pickup ZIP code."""
    return df.groupBy("pickup_date", "pickup_zip").agg(
        F.count("*").alias("trips"),
        F.sum("fare_amount").alias("total_fare"),
        F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance_miles"),
        F.round(F.avg("trip_minutes"), 1).alias("avg_trip_minutes"),
    )
