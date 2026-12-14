"""
Glue job: silver_dim_date  (bronze -> silver, parallel)
The supplied date_dim covers 2023 only, while orders run 2020-2024.
Builds a 2020-01-01..2026-12-31 calendar with the same columns and US holidays;
supplied rows are kept as-is where they exist.
"""
from pyspark.sql import functions as F

from common.gp_io import get_args, init, write_iceberg
from common.transforms import build_dim_date

args = get_args(["bronze_path", "warehouse_path"])
glue, spark, job = init(args)

bronze = spark.read.parquet(f"{args['bronze_path'].rstrip('/')}/date_dim/")
latest = bronze.agg(F.max("ingest_date")).first()[0]
supplied = bronze.filter(F.col("ingest_date") == latest).drop("ingest_date", "ingested_at_utc")

dim_date = build_dim_date(spark, supplied)
write_iceberg(dim_date, "gp_silver.dim_date")
print(f"[silver_dim_date] rows={dim_date.count()}")
job.commit()
