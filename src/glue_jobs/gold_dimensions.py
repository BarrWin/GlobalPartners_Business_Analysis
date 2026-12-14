"""
Glue job A: gold_dimensions  (silver -> gold, first gold step)
dim_customer (SCD Type 2 on loyalty status), dim_restaurant, dim_item, dim_date.
Full rebuild each run: the tables are small and the result is the same on re-run.
"""
from common.gp_io import get_args, init, read_table, write_iceberg
from common.transforms import dim_customer_scd2, dim_item, dim_restaurant

args = get_args(["warehouse_path"])
glue, spark, job = init(args)

items = read_table(spark, "gp_silver.order_items").cache()
write_iceberg(dim_customer_scd2(items), "gp_gold.dim_customer")
write_iceberg(dim_restaurant(items), "gp_gold.dim_restaurant")
write_iceberg(dim_item(items), "gp_gold.dim_item")
write_iceberg(read_table(spark, "gp_silver.dim_date"), "gp_gold.dim_date")
job.commit()
