"""
GlobalPartners - Glue job plumbing: arguments, Spark/Glue context, table I/O.

Storage layout (one S3 bucket per layer, KMS-encrypted):
  Bronze : Parquet files      s3://<bronze>/<table>/ingest_date=YYYY-MM-DD/
  Silver : Apache Iceberg     glue_catalog.gp_silver.<table>
  Gold   : Apache Iceberg     glue_catalog.gp_gold.<table>
Iceberg tables are registered in the Glue Data Catalog, so Athena and
Power BI see them as soon as a job commits.
"""
import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext


def get_args(required, optional=None):
    """Required Glue arguments plus optional ones with defaults."""
    optional = optional or {}
    present = [k for k in optional if f"--{k}" in sys.argv]
    args = getResolvedOptions(sys.argv, ["JOB_NAME"] + list(required) + present)
    for k, v in optional.items():
        args.setdefault(k, v)
    return args


def init(args):
    """Glue + Spark session with the Iceberg catalog bound to the Glue Data Catalog."""
    warehouse = args["warehouse_path"]
    sc = SparkContext.getOrCreate()
    glue = GlueContext(sc)
    spark = glue.spark_session
    # Iceberg extensions are a static setting: Glue applies them at startup from the job's
    # --conf argument (see infra/). Only runtime-settable options are set here.
    conf = {
        "spark.sql.catalog.glue_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.glue_catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.glue_catalog.warehouse": warehouse,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
    }
    for k, v in conf.items():
        if spark.conf.get(k, None) is None or k.startswith("spark.sql.s"):
            spark.conf.set(k, v)
    job = Job(glue)
    job.init(args["JOB_NAME"], args)
    return glue, spark, job


def today_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def write_iceberg(df, table, partition_by=None, mode="replace"):
    """
    mode="replace"             : full rebuild of the table (idempotent).
    mode="overwrite_partitions": replace only the partitions present in df
                                 (daily snapshot re-runs give the same result).
    """
    writer = df.writeTo(f"glue_catalog.{table}").using("iceberg") \
               .tableProperty("format-version", "2") \
               .tableProperty("write.parquet.compression-codec", "snappy")
    if partition_by:
        from pyspark.sql.functions import col
        writer = writer.partitionedBy(*[col(c) for c in partition_by])
    if mode == "overwrite_partitions" and table_exists(df.sparkSession, table):
        df.writeTo(f"glue_catalog.{table}").overwritePartitions()
    else:
        writer.createOrReplace()


def table_exists(spark, table):
    db, name = table.split(".")
    return spark.sql(f"SHOW TABLES IN glue_catalog.{db}").filter(f"tableName = '{name}'").count() > 0


def read_table(spark, table):
    return spark.table(f"glue_catalog.{table}")
