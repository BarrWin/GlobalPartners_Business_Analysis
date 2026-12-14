"""
Glue job C: gold_customer_daily_clv  (runs after B, in parallel with D)
One row per customer per day: CLV, CLV tier, RFM scores and segment, churn signals.

--mode backfill : every snapshot date from the first order to --snapshot_date
--mode daily    : only --snapshot_date (default for the scheduled run)
--snapshot_date : default = latest order date in fact_order
Partitions are overwritten, so a re-run of the same day gives the same rows.
"""
from pyspark.sql import functions as F

from common.gp_io import get_args, init, read_table, write_iceberg
from common.transforms import customer_daily_clv

args = get_args(["warehouse_path"], {"mode": "daily", "snapshot_date": None, "lifespan_months": "24"})
glue, spark, job = init(args)

orders = read_table(spark, "gp_gold.fact_order")
dim_cust = read_table(spark, "gp_gold.dim_customer")
end = args["snapshot_date"] or str(orders.agg(F.max("date_key")).first()[0])
start = str(orders.agg(F.min("date_key")).first()[0]) if args["mode"] == "backfill" else end

clv = customer_daily_clv(orders, dim_cust, start, end, float(args["lifespan_months"]))
write_iceberg(clv, "gp_gold.fact_customer_daily_clv", partition_by=["snapshot_date"],
              mode="overwrite_partitions")
print(f"[gold_customer_daily_clv] mode={args['mode']} {start}..{end}")
job.commit()
