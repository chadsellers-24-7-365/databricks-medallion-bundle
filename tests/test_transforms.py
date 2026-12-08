from datetime import date, datetime
from decimal import Decimal

from taxi_transforms import (
    SILVER_EXPECTATIONS,
    add_ingest_metadata,
    clean_trips,
    daily_zip_summary,
    passes_expectations,
)

COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "pickup_zip",
    "dropoff_zip",
]


def raw_trips(spark, rows):
    return add_ingest_metadata(spark.createDataFrame(rows, COLUMNS))


def trip(pickup, dropoff, distance=2.0, fare=10.0, zip_code=10001):
    return (pickup, dropoff, distance, fare, zip_code, 10002)


def test_bronze_adds_ingest_timestamp(spark):
    df = raw_trips(spark, [trip(datetime(2016, 1, 1, 8, 0), datetime(2016, 1, 1, 8, 15))])
    assert df.columns == [*COLUMNS, "_ingested_at"]
    assert df.first()["_ingested_at"] is not None


def test_clean_trips_types_and_derived_fields(spark):
    df = clean_trips(
        raw_trips(spark, [trip(datetime(2016, 1, 1, 8, 0), datetime(2016, 1, 1, 8, 15, 30))])
    )
    row = df.first()
    assert row["pickup_date"] == date(2016, 1, 1)
    assert row["trip_minutes"] == 15.5
    assert row["fare_amount"] == Decimal("10.00")
    assert dict(df.dtypes)["pickup_zip"] == "int"


def test_expectations_drop_invalid_rows(spark):
    start = datetime(2016, 1, 1, 8, 0)
    rows = [
        trip(start, datetime(2016, 1, 1, 8, 20)),  # valid
        trip(None, datetime(2016, 1, 1, 8, 20)),  # missing pickup
        trip(start, datetime(2016, 1, 1, 8, 20), distance=0.0),  # no distance
        trip(start, datetime(2016, 1, 1, 8, 20), fare=-5.0),  # negative fare
        trip(start, datetime(2016, 1, 1, 15, 0)),  # longer than 6 hours
    ]
    silver = clean_trips(raw_trips(spark, rows)).filter(passes_expectations(SILVER_EXPECTATIONS))
    assert silver.count() == 1
    assert silver.first()["trip_minutes"] == 20.0


def test_daily_zip_summary_aggregates(spark):
    start = datetime(2016, 1, 1, 8, 0)
    rows = [
        trip(start, datetime(2016, 1, 1, 8, 10), distance=1.0, fare=8.0),
        trip(start, datetime(2016, 1, 1, 8, 30), distance=3.0, fare=12.5),
        trip(start, datetime(2016, 1, 1, 8, 20), zip_code=10003),
    ]
    gold = daily_zip_summary(clean_trips(raw_trips(spark, rows)))
    summary = {r["pickup_zip"]: r for r in gold.collect()}
    assert summary[10001]["trips"] == 2
    assert summary[10001]["total_fare"] == Decimal("20.50")
    assert summary[10001]["avg_distance_miles"] == 2.0
    assert summary[10001]["avg_trip_minutes"] == 20.0
    assert summary[10003]["trips"] == 1
