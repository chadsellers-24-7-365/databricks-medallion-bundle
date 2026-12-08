from pyspark import pipelines as dp

from taxi_transforms import add_ingest_metadata

SOURCE_TABLE = spark.conf.get("source_table")


@dp.table(comment="Raw taxi trips, ingested incrementally from the source table.")
def bronze_trips():
    return add_ingest_metadata(spark.readStream.table(SOURCE_TABLE))
