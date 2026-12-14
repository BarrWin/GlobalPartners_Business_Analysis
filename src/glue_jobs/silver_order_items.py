"""
Glue job: silver_order_items  (bronze -> silver, runs in parallel with the other silver jobs)
Clean order lines: line totals, de-duplication, test-app removal, category clean-up,
Eastern-time order date and hour, card masking. Bad rows go to a quarantine table.
"""
from common.gp_io import get_args, init, write_iceberg
from common.transforms import silver_order_items

args = get_args(["bronze_path", "warehouse_path"])
glue, spark, job = init(args)

bronze = spark.read.parquet(f"{args['bronze_path'].rstrip('/')}/order_items/")
clean, quarantine = silver_order_items(bronze)

write_iceberg(clean, "gp_silver.order_items", partition_by=["order_date"])
write_iceberg(quarantine, "gp_silver.order_items_quarantine")
print(f"[silver_order_items] clean={clean.count()} quarantined={quarantine.count()}")
job.commit()
