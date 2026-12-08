from pyspark import pipelines as dp

from taxi_transforms import daily_zip_summary


@dp.materialized_view(comment="Daily trips, revenue and averages by pickup ZIP code.")
def gold_daily_zip_summary():
    return daily_zip_summary(spark.read.table("silver_trips"))
