"""
GlobalPartners - PySpark transformation logic shared by every Glue job.

Every function takes and returns Spark DataFrames, with no AWS I/O,
so the logic can be unit-tested with a local SparkSession (tests/).
Job scripts in src/glue_jobs/ only read inputs, call these functions
and write outputs.
"""
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOCAL_TZ = "America/New_York"          # business day = Eastern time
BULK_QTY = 20                           # catering-size line threshold
CHURN_DAYS = 45                         # at-risk after 45 days without an order
LOOKBACK_DAYS = 365                     # RFM / spend-change window (12 months)
HIGH_DATE = "9999-12-31 00:00:00"


# --------------------------------------------------------------------------- #
# Silver: order_items
# --------------------------------------------------------------------------- #
def clean_category(col):
    """Trim, drop pasted URLs and trailing digits, merge spelling variants."""
    c = F.trim(col)
    c = F.regexp_replace(c, r"https?://\S+", "")
    c = F.regexp_replace(c, r"\d+$", "")
    c = F.regexp_replace(c, r"\s{2,}", " ")
    c = F.trim(c)
    c = F.when(F.lower(c).isin("kid's", "kids", "kid's meals", "kids meals"), F.lit("Kids")).otherwise(c)
    return F.when((c.isNull()) | (c == ""), F.lit("Uncategorized")).otherwise(c)


def silver_order_items(bronze: DataFrame):
    """Return (clean, quarantine) DataFrames from bronze order_items."""
    df = bronze.select([F.col(c).alias(c.lower()) for c in bronze.columns])

    bad = (F.col("lineitem_id").isNull() | F.col("order_id").isNull()
           | F.col("creation_time_utc").isNull())
    quarantine = (df.filter(bad)
                    .withColumn("quarantine_reason", F.lit("missing key or timestamp")))

    df = df.filter(~bad)
    df = df.filter(~F.upper(F.col("app_name")).contains("DEVELOPMENT"))     # test orders

    # one row per line item (keep the newest replicated row)
    w = Window.partitionBy("lineitem_id").orderBy(F.col("item_row_id").desc())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    ts = F.col("creation_time_utc").cast("timestamp")
    local = F.from_utc_timestamp(ts, LOCAL_TZ)
    qty = F.col("item_quantity").cast("int")
    price = F.col("item_price").cast("decimal(12,2)")

    clean = (df
        .withColumn("creation_time_utc", ts)
        .withColumn("order_ts_local", local)
        .withColumn("order_date", F.to_date(local))
        .withColumn("order_hour", F.hour(local))
        .withColumn("item_quantity", qty)
        .withColumn("line_revenue", price)                       # ITEM_PRICE is the line total
        .withColumn("unit_price", F.when(qty > 0, (price / qty).cast("decimal(12,4)")))
        .withColumn("item_category", clean_category(F.col("item_category")))
        .withColumn("item_name", F.trim(F.col("item_name")))
        .withColumn("is_loyalty", F.col("is_loyalty").cast("boolean"))
        .withColumn("is_guest", F.col("user_id").isNull())
        .withColumn("is_bulk_order", qty >= BULK_QTY)
        .withColumn("printed_card_number",                        # mask: keep last 4
                    F.when(F.col("printed_card_number").isNotNull(),
                           F.concat(F.lit("****"), F.substring(F.col("printed_card_number"), -4, 4))))
        .select("item_row_id", "order_id", "lineitem_id", "user_id", "restaurant_id",
                "app_name", "currency", "creation_time_utc", "order_ts_local", "order_date",
                "order_hour", "is_loyalty", "printed_card_number", "is_guest",
                "item_category", "item_name", "item_quantity", "unit_price",
                "line_revenue", "is_bulk_order"))
    return clean, quarantine


# --------------------------------------------------------------------------- #
# Silver: order_item_options
# --------------------------------------------------------------------------- #
def silver_order_item_options(bronze_options: DataFrame, bronze_items: DataFrame):
    """Return (clean, quarantine). Orphans = no matching line item in the source."""
    df = bronze_options.select([F.col(c).alias(c.lower()) for c in bronze_options.columns])
    keys = ["order_id", "lineitem_id", "option_group_name", "option_name",
            "option_price", "option_quantity"]

    # exact duplicates: keep the first replicated row
    w = Window.partitionBy(*keys).orderBy("option_row_id")
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    items = (bronze_items.select([F.col(c).alias(c.lower()) for c in bronze_items.columns])
             .select("order_id", "lineitem_id").dropna().dropDuplicates())
    joined = df.join(items.withColumn("_has_item", F.lit(True)), ["order_id", "lineitem_id"], "left")

    quarantine = (joined.filter(F.col("_has_item").isNull()).drop("_has_item")
                        .withColumn("quarantine_reason", F.lit("orphan option: no line item")))
    price = F.col("option_price").cast("decimal(12,2)")
    qty = F.coalesce(F.col("option_quantity").cast("int"), F.lit(1))
    clean = (joined.filter(F.col("_has_item")).drop("_has_item")
        .withColumn("option_price", price)
        .withColumn("option_quantity", qty)
        .withColumn("option_amount", (price * qty).cast("decimal(12,2)"))
        .withColumn("is_discount", price < 0)                     # brief's rule, SME-approved
        .select("option_row_id", "order_id", "lineitem_id", "option_group_name",
                "option_name", "option_price", "option_quantity", "option_amount", "is_discount"))
    return clean, quarantine


# --------------------------------------------------------------------------- #
# Silver: dim_date (calendar 2020-2026 with US holidays)
# --------------------------------------------------------------------------- #
def _nth_weekday(year, month, weekday, n):
    d = date(year, month, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7)
    return d + timedelta(weeks=n - 1)


def _last_weekday(year, month, weekday):
    d = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def us_holidays(year):
    """Holiday names follow the supplied date_dim file."""
    h = {
        date(year, 1, 1): "New Year's Day",
        _nth_weekday(year, 1, 0, 3): "Martin Luther King Jr.",
        _nth_weekday(year, 2, 0, 3): "Washington's Birthday",
        _last_weekday(year, 5, 0): "Memorial Day",
        date(year, 7, 4): "Indep. Day",
        _nth_weekday(year, 9, 0, 1): "Labor Day",
        _nth_weekday(year, 10, 0, 2): "Columbus Day",
        date(year, 11, 11): "Veterans Day",
        _nth_weekday(year, 11, 3, 4): "Thanksgiving Day",
        date(year, 12, 25): "Christmas",
    }
    if year >= 2021:
        h[date(year, 6, 19)] = "Juneteenth"
    ny = date(year, 1, 1)
    if ny.weekday() == 6:                                         # Sunday -> Monday observed
        h[ny + timedelta(days=1)] = "New Year's Day Observed"
    return h


def build_dim_date(spark: SparkSession, supplied: DataFrame = None,
                   start=date(2020, 1, 1), end=date(2026, 12, 31)) -> DataFrame:
    rows, hol = [], {}
    for y in range(start.year, end.year + 1):
        hol.update(us_holidays(y))
    d = start
    while d <= end:
        name = hol.get(d)
        rows.append((d, d.year, d.month, d.isocalendar()[1], d.strftime("%A"),
                     d.weekday() >= 5, name is not None, name))
        d += timedelta(days=1)
    schema = T.StructType([
        T.StructField("date_key", T.DateType()), T.StructField("year", T.IntegerType()),
        T.StructField("month", T.IntegerType()), T.StructField("week", T.IntegerType()),
        T.StructField("day_of_week", T.StringType()), T.StructField("is_weekend", T.BooleanType()),
        T.StructField("is_holiday", T.BooleanType()), T.StructField("holiday_name", T.StringType())])
    gen = spark.createDataFrame(rows, schema)
    if supplied is None:
        return gen.withColumn("source", F.lit("generated"))

    sup = (supplied.select([F.col(c).alias(c.lower()) for c in supplied.columns])
           .select(F.col("date_key").cast("date"), F.col("year").cast("int"),
                   F.col("month").cast("int"), F.col("week").cast("int"), "day_of_week",
                   F.col("is_weekend").cast("boolean"), F.col("is_holiday").cast("boolean"),
                   F.when(F.trim("holiday_name") != "", F.trim("holiday_name")).alias("holiday_name"))
           .withColumn("source", F.lit("supplied")))
    # supplied rows win where they exist
    return (gen.join(sup.select("date_key"), "date_key", "left_anti")
               .withColumn("source", F.lit("generated"))
               .unionByName(sup))


# --------------------------------------------------------------------------- #
# Gold A: dimensions
# --------------------------------------------------------------------------- #
def dim_customer_scd2(items: DataFrame) -> DataFrame:
    """One row per customer per loyalty-status period (SCD Type 2)."""
    orders = (items.filter(F.col("user_id").isNotNull())
              .groupBy("user_id", "order_id")
              .agg(F.min("creation_time_utc").alias("ts"), F.first("is_loyalty").alias("is_loyalty"),
                   F.first("app_name").alias("app_name"), F.first("printed_card_number").alias("card")))
    w = Window.partitionBy("user_id").orderBy("ts", "order_id")
    seg = (orders
           .withColumn("_prev", F.lag("is_loyalty").over(w))
           .withColumn("_chg", F.when(F.col("_prev").isNull() | (F.col("_prev") != F.col("is_loyalty")), 1).otherwise(0))
           .withColumn("_seg", F.sum("_chg").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    first = (orders.withColumn("_r", F.row_number().over(w)).filter("_r = 1")
             .select("user_id", F.col("ts").alias("first_order_ts"), F.col("app_name").alias("acquisition_app")))
    versions = (seg.groupBy("user_id", "_seg")
                .agg(F.min("ts").alias("valid_from"), F.first("is_loyalty").alias("is_loyalty"),
                     F.max("card").alias("printed_card_number")))
    wv = Window.partitionBy("user_id").orderBy("valid_from")
    return (versions
            .withColumn("valid_to", F.coalesce(F.lead("valid_from").over(wv), F.lit(HIGH_DATE).cast("timestamp")))
            .withColumn("is_current", F.col("valid_to") == F.lit(HIGH_DATE).cast("timestamp"))
            .withColumn("version", F.row_number().over(wv))
            .join(first, "user_id")
            .withColumn("first_order_date", F.to_date(F.from_utc_timestamp("first_order_ts", LOCAL_TZ)))
            .withColumn("customer_sk", F.xxhash64("user_id", "valid_from"))
            .select("customer_sk", "user_id", "version", "is_loyalty", "printed_card_number",
                    "first_order_date", "acquisition_app", "valid_from", "valid_to", "is_current"))


def dim_restaurant(items: DataFrame) -> DataFrame:
    return (items.groupBy("restaurant_id")
            .agg(F.min("order_date").alias("first_order_date"), F.max("order_date").alias("last_order_date"),
                 F.countDistinct("order_id").alias("lifetime_orders"))
            .withColumn("restaurant_sk", F.xxhash64("restaurant_id"))
            .select("restaurant_sk", "restaurant_id", "first_order_date", "last_order_date", "lifetime_orders"))


def dim_item(items: DataFrame) -> DataFrame:
    return (items.select("item_name", "item_category").dropDuplicates()
            .withColumn("item_sk", F.xxhash64("item_name", "item_category"))
            .select("item_sk", "item_name", "item_category"))


# --------------------------------------------------------------------------- #
# Gold B: facts
# --------------------------------------------------------------------------- #
def fact_order_line(items, options, dim_cust, dim_rest, dim_itm) -> DataFrame:
    opt = (options.groupBy("order_id", "lineitem_id")
           .agg(F.sum(F.when(F.col("option_amount") > 0, F.col("option_amount")).otherwise(0)).alias("option_revenue"),
                F.sum(F.when(F.col("option_amount") < 0, -F.col("option_amount")).otherwise(0)).alias("discount_amount"),
                F.count("*").alias("option_count")))
    c = dim_cust.select("customer_sk", F.col("user_id").alias("_uid"), "valid_from", "valid_to")
    f0 = (items.join(opt, ["order_id", "lineitem_id"], "left")
          .fillna(0, ["option_revenue", "discount_amount", "option_count"]))
    f = (f0.join(c, (f0.user_id == c._uid) & (f0.creation_time_utc >= c.valid_from)
                 & (f0.creation_time_utc < c.valid_to), "left")
         .join(dim_rest.select("restaurant_id", "restaurant_sk"), "restaurant_id", "left")
         .join(dim_itm, ["item_name", "item_category"], "left"))
    gross = (F.col("line_revenue") + F.col("option_revenue")).cast("decimal(12,2)")
    return (f.withColumn("gross_revenue", gross)
             .withColumn("net_revenue", (gross - F.col("discount_amount")).cast("decimal(12,2)"))
             .withColumn("is_discounted", F.col("discount_amount") > 0)
             .withColumnRenamed("order_date", "date_key")
             .select("order_id", "lineitem_id", "date_key", "order_hour", "customer_sk", "user_id",
                     "restaurant_sk", "restaurant_id", "item_sk", "item_category", "app_name",
                     "is_loyalty", "is_guest", "is_bulk_order", "item_quantity", "unit_price",
                     "line_revenue", "option_revenue", "discount_amount", "gross_revenue",
                     "net_revenue", "is_discounted", "option_count", "creation_time_utc"))


def fact_order(lines: DataFrame) -> DataFrame:
    return (lines.groupBy("order_id")
            .agg(F.first("date_key").alias("date_key"), F.first("order_hour").alias("order_hour"),
                 F.first("customer_sk").alias("customer_sk"), F.first("user_id").alias("user_id"),
                 F.first("restaurant_sk").alias("restaurant_sk"), F.first("restaurant_id").alias("restaurant_id"),
                 F.first("app_name").alias("app_name"), F.first("is_loyalty").alias("is_loyalty"),
                 F.first("is_guest").alias("is_guest"), F.min("creation_time_utc").alias("creation_time_utc"),
                 F.count("*").alias("line_count"), F.sum("item_quantity").alias("item_quantity"),
                 F.sum("gross_revenue").alias("gross_revenue"), F.sum("discount_amount").alias("discount_amount"),
                 F.sum("net_revenue").alias("net_revenue"), F.max("is_discounted").alias("is_discounted"),
                 F.max("is_bulk_order").alias("has_bulk_line")))


# --------------------------------------------------------------------------- #
# Gold C: customer daily CLV snapshot
# --------------------------------------------------------------------------- #
def customer_daily_clv(orders: DataFrame, dim_cust: DataFrame, start_date, end_date,
                       lifespan_months: float = 24.0) -> DataFrame:
    """
    One row per known customer per day, for snapshot dates start_date..end_date
    (inclusive, 'YYYY-MM-DD'). History before start_date is still used for the
    cumulative and rolling measures, so a single day can be computed alone.
    """
    o = orders.filter(F.col("user_id").isNotNull())
    daily = (o.groupBy("user_id", F.col("date_key").alias("d"))
             .agg(F.countDistinct("order_id").alias("day_orders"), F.sum("net_revenue").alias("day_revenue")))
    first = daily.groupBy("user_id").agg(F.min("d").alias("first_order_date"))

    grid = (first.filter(F.col("first_order_date") <= F.lit(end_date))
            .select("user_id", "first_order_date",
                    F.explode(F.sequence(F.col("first_order_date"), F.lit(end_date).cast("date"))).alias("snapshot_date")))
    g = (grid.join(daily.withColumnRenamed("d", "snapshot_date"), ["user_id", "snapshot_date"], "left")
         .fillna(0, ["day_orders", "day_revenue"])
         .withColumn("_day", F.datediff("snapshot_date", F.lit("1970-01-01"))))

    w_all = Window.partitionBy("user_id").orderBy("_day").rowsBetween(Window.unboundedPreceding, 0)
    w_12m = Window.partitionBy("user_id").orderBy("_day").rangeBetween(-(LOOKBACK_DAYS - 1), 0)
    w_prev = Window.partitionBy("user_id").orderBy("_day").rangeBetween(-(2 * LOOKBACK_DAYS - 1), -LOOKBACK_DAYS)

    g = (g.withColumn("cumulative_orders", F.sum("day_orders").over(w_all))
          .withColumn("cumulative_revenue", F.sum("day_revenue").over(w_all).cast("decimal(14,2)"))
          .withColumn("last_order_date", F.last(F.when(F.col("day_orders") > 0, F.col("snapshot_date")), True).over(w_all))
          .withColumn("orders_12m", F.sum("day_orders").over(w_12m))
          .withColumn("revenue_12m", F.sum("day_revenue").over(w_12m).cast("decimal(14,2)"))
          .withColumn("revenue_prev_12m", F.sum("day_revenue").over(w_prev).cast("decimal(14,2)"))
          .filter(F.col("snapshot_date") >= F.lit(start_date).cast("date")))

    days_active = F.datediff("snapshot_date", "first_order_date")
    months_active = F.greatest(days_active / F.lit(30.44), F.lit(1.0))
    aov = F.col("cumulative_revenue") / F.col("cumulative_orders")
    g = (g.withColumn("days_since_first_order", days_active)
          .withColumn("recency_days", F.datediff("snapshot_date", "last_order_date"))
          .withColumn("avg_order_value", aov.cast("decimal(12,2)"))
          .withColumn("orders_per_month", (F.col("cumulative_orders") / months_active).cast("decimal(10,4)"))
          .withColumn("avg_gap_days", F.when(F.col("cumulative_orders") > 1,
                      (F.datediff("last_order_date", "first_order_date") / (F.col("cumulative_orders") - 1)).cast("decimal(10,2)")))
          .withColumn("spend_change_pct", F.when(F.col("revenue_prev_12m") > 0,
                      ((F.col("revenue_12m") - F.col("revenue_prev_12m")) / F.col("revenue_prev_12m") * 100).cast("decimal(10,2)")))
          .withColumn("predicted_clv", (aov * F.col("orders_per_month") * F.lit(lifespan_months)).cast("decimal(14,2)"))
          .withColumn("churn_flag", F.col("recency_days") > CHURN_DAYS))

    by_day = Window.partitionBy("snapshot_date")
    g = (g.withColumn("clv_percentile", F.percent_rank().over(by_day.orderBy("cumulative_revenue")))
          .withColumn("clv_tier", F.when(F.col("clv_percentile") >= 0.8, "High")
                                   .when(F.col("clv_percentile") < 0.2, "Low").otherwise("Medium"))
          .withColumn("r_score", F.ntile(5).over(by_day.orderBy(F.col("recency_days").desc())))
          .withColumn("f_score", F.ntile(5).over(by_day.orderBy("orders_12m", "cumulative_orders")))
          .withColumn("m_score", F.ntile(5).over(by_day.orderBy("revenue_12m", "cumulative_revenue")))
          .withColumn("rfm_segment",
                      F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4) & (F.col("m_score") >= 4), "VIP")
                       .when((F.col("cumulative_orders") == 1) & (F.col("r_score") >= 4), "New")
                       .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2), "Churn risk")
                       .otherwise("Regular")))

    # customer version (loyalty status) valid on the snapshot date
    c = dim_cust.select("customer_sk", F.col("user_id").alias("_uid"), "is_loyalty",
                        F.to_date(F.from_utc_timestamp("valid_from", LOCAL_TZ)).alias("_vf"),
                        F.to_date(F.from_utc_timestamp("valid_to", LOCAL_TZ)).alias("_vt"))
    g = g.join(c, (g.user_id == c._uid) & (g.snapshot_date >= c._vf) & (g.snapshot_date < c._vt), "left")
    # a status change on the snapshot day itself: keep the newest version
    w_v = Window.partitionBy("user_id", "snapshot_date").orderBy(F.col("_vf").desc())
    g = g.withColumn("_rn", F.row_number().over(w_v)).filter("_rn = 1")

    return g.select(
        "snapshot_date", "user_id", "customer_sk", "is_loyalty", "first_order_date", "last_order_date",
        "days_since_first_order", "recency_days", "cumulative_orders", "cumulative_revenue",
        "avg_order_value", "orders_per_month", "avg_gap_days", "orders_12m", "revenue_12m",
        "revenue_prev_12m", "spend_change_pct", "predicted_clv", "clv_percentile", "clv_tier",
        "r_score", "f_score", "m_score", "rfm_segment", "churn_flag")


# --------------------------------------------------------------------------- #
# Gold D: aggregates for the dashboards
# --------------------------------------------------------------------------- #
def agg_sales_daily(lines: DataFrame) -> DataFrame:
    return (lines.groupBy("date_key", "restaurant_id", "item_category", "order_hour")
            .agg(F.countDistinct("order_id").alias("orders"), F.sum("item_quantity").alias("items"),
                 F.sum("gross_revenue").alias("gross_revenue"), F.sum("discount_amount").alias("discount_amount"),
                 F.sum("net_revenue").alias("net_revenue")))


def agg_location_performance(orders: DataFrame) -> DataFrame:
    o = orders.withColumn("month", F.trunc("date_key", "month"))
    cust_m = o.filter(F.col("user_id").isNotNull()).select("restaurant_id", "month", "user_id").distinct()
    prev = cust_m.withColumn("month", F.add_months("month", 1)).withColumn("_prev", F.lit(1))
    ret = (cust_m.join(prev, ["restaurant_id", "month", "user_id"], "left")
           .groupBy("restaurant_id", "month")
           .agg(F.count("*").alias("customers"), F.sum(F.coalesce("_prev", F.lit(0))).alias("returning_customers")))
    base = (o.groupBy("restaurant_id", "month")
            .agg(F.countDistinct("order_id").alias("orders"), F.sum("net_revenue").alias("net_revenue"),
                 F.sum("gross_revenue").alias("gross_revenue"), F.countDistinct("date_key").alias("trading_days")))
    w = Window.partitionBy("month").orderBy(F.col("net_revenue").desc())
    return (base.join(ret, ["restaurant_id", "month"], "left").fillna(0, ["customers", "returning_customers"])
            .withColumn("avg_order_value", (F.col("net_revenue") / F.col("orders")).cast("decimal(12,2)"))
            .withColumn("orders_per_day", (F.col("orders") / F.col("trading_days")).cast("decimal(10,2)"))
            .withColumn("retention_rate", F.when(F.col("customers") > 0,
                        (F.col("returning_customers") / F.col("customers")).cast("decimal(6,4)")))
            .withColumn("revenue_rank", F.rank().over(w)))


def agg_loyalty_comparison(orders: DataFrame) -> DataFrame:
    o = (orders.filter(F.col("user_id").isNotNull())
         .withColumn("month", F.trunc("date_key", "month")))
    per_cust = (o.groupBy("month", "is_loyalty", "user_id")
                .agg(F.countDistinct("order_id").alias("n"), F.sum("net_revenue").alias("rev")))
    return (per_cust.groupBy("month", "is_loyalty")
            .agg(F.count("*").alias("customers"), F.sum("n").alias("orders"), F.sum("rev").alias("net_revenue"),
                 F.sum(F.when(F.col("n") >= 2, 1).otherwise(0)).alias("repeat_customers"))
            .withColumn("avg_spend_per_customer", (F.col("net_revenue") / F.col("customers")).cast("decimal(12,2)"))
            .withColumn("avg_order_value", (F.col("net_revenue") / F.col("orders")).cast("decimal(12,2)"))
            .withColumn("repeat_rate", (F.col("repeat_customers") / F.col("customers")).cast("decimal(6,4)")))


def agg_discount_effectiveness(orders: DataFrame) -> DataFrame:
    return (orders.groupBy("date_key", "restaurant_id", "is_discounted")
            .agg(F.countDistinct("order_id").alias("orders"), F.sum("gross_revenue").alias("gross_revenue"),
                 F.sum("discount_amount").alias("discount_amount"), F.sum("net_revenue").alias("net_revenue")))
