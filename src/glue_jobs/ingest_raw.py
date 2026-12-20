"""
Glue job: ingest_raw
Reads the three source tables from the on-prem SQL Server (Amazon RDS for SQL Server
Express in its own VPC in a neighboring Availability Zone) over JDBC through the
Site-to-Site VPN, and lands them in S3 Raw as Parquet, partitioned by ingest_date.

- order_items / order_item_options: incremental. Glue job bookmarks remember
  the highest item_row_id / option_row_id read, so each run copies only new rows.
  A failed run does not commit its bookmark, so a re-run reads the same rows again.
- date_dim: small, read in full every run.

Arguments: --connection_name  --raw_path  [--ingest_date YYYY-MM-DD]
"""
from pyspark.sql import functions as F

from common.gp_io import get_args, init, today_utc

args = get_args(["connection_name", "raw_path", "warehouse_path"], {"ingest_date": None})
glue, spark, job = init(args)
ingest_date = args["ingest_date"] or today_utc()

TABLES = [
    ("order_items", "item_row_id"),
    ("order_item_options", "option_row_id"),
    ("date_dim", None),
]

for table, bookmark_key in TABLES:
    opts = {
        "useConnectionProperties": "true",
        "connectionName": args["connection_name"],
        "dbtable": f"dbo.{table}",
    }
    if bookmark_key:
        opts.update({"jobBookmarkKeys": [bookmark_key], "jobBookmarkKeysSortOrder": "asc"})
    dyf = glue.create_dynamic_frame.from_options(
        connection_type="sqlserver",
        connection_options=opts,
        transformation_ctx=f"src_{table}" if bookmark_key else "",   # "" = no bookmark
    )
    df = dyf.toDF()
    rows = df.count()
    print(f"[ingest_raw] {table}: {rows} new rows")
    if rows == 0:
        continue
    (df.withColumn("ingest_date", F.lit(ingest_date))
       .withColumn("ingested_at_utc", F.current_timestamp())
       .write.mode("overwrite" if not bookmark_key else "append")
       .partitionBy("ingest_date")
       .parquet(f"{args['raw_path'].rstrip('/')}/{table}/"))

job.commit()   # commits the bookmarks only when every table succeeded
