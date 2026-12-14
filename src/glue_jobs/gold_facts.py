"""
Glue job B: gold_facts  (runs after A)
fact_order_line (grain: line item) and fact_order (grain: order).
Revenue: line_revenue = ITEM_PRICE (already the line total) + positive options;
net = gross - discounts (negative options).
"""
from common.gp_io import get_args, init, read_table, write_iceberg
from common.transforms import fact_order, fact_order_line

args = get_args(["warehouse_path"])
glue, spark, job = init(args)

lines = fact_order_line(
    read_table(spark, "gp_silver.order_items"),
    read_table(spark, "gp_silver.order_item_options"),
    read_table(spark, "gp_gold.dim_customer"),
    read_table(spark, "gp_gold.dim_restaurant"),
    read_table(spark, "gp_gold.dim_item"),
).cache()

write_iceberg(lines, "gp_gold.fact_order_line", partition_by=["date_key"])
write_iceberg(fact_order(lines), "gp_gold.fact_order", partition_by=["date_key"])
job.commit()
