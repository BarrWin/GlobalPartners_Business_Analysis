"""
Glue job: silver_order_item_options  (bronze -> silver, parallel)
Remove exact duplicate option rows, quarantine options with no matching line
item, flag discounts (option_price < 0, the SME-approved rule).
"""
from common.gp_io import get_args, init, write_iceberg
from common.transforms import silver_order_item_options

args = get_args(["bronze_path", "warehouse_path"])
glue, spark, job = init(args)

base = args["bronze_path"].rstrip("/")
options = spark.read.parquet(f"{base}/order_item_options/")
items = spark.read.parquet(f"{base}/order_items/")
clean, quarantine = silver_order_item_options(options, items)

write_iceberg(clean, "gp_silver.order_item_options")
write_iceberg(quarantine, "gp_silver.order_item_options_quarantine")
print(f"[silver_order_item_options] clean={clean.count()} quarantined={quarantine.count()}")
job.commit()
