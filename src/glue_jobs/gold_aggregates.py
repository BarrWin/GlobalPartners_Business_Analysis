"""
Glue job D: gold_aggregates  (runs after B, in parallel with C)
Small pre-computed tables, one per Power BI page.
"""
from common.gp_io import get_args, init, read_table, write_iceberg
from common.transforms import (agg_discount_effectiveness, agg_location_performance,
                               agg_loyalty_comparison, agg_sales_daily)

args = get_args(["warehouse_path"])
glue, spark, job = init(args)

lines = read_table(spark, "gp_gold.fact_order_line")
orders = read_table(spark, "gp_gold.fact_order").cache()

write_iceberg(agg_sales_daily(lines), "gp_gold.agg_sales_daily")
write_iceberg(agg_location_performance(orders), "gp_gold.agg_location_performance")
write_iceberg(agg_loyalty_comparison(orders), "gp_gold.agg_loyalty_comparison")
write_iceberg(agg_discount_effectiveness(orders), "gp_gold.agg_discount_effectiveness")
job.commit()
