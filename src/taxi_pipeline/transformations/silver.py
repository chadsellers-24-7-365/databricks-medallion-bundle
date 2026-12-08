from pyspark import pipelines as dp

from taxi_transforms import SILVER_EXPECTATIONS, clean_trips


@dp.table(comment="Cleaned, typed taxi trips. Rows failing a quality rule are dropped.")
@dp.expect_all_or_drop(SILVER_EXPECTATIONS)
def silver_trips():
    return clean_trips(spark.readStream.table("bronze_trips"))
