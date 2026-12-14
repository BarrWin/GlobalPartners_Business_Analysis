"""Unit tests for src/common/transforms.py (local Spark, no AWS)."""
from datetime import date

from common import transforms as t

ITEM_COLS = ("item_row_id long, app_name string, restaurant_id string, creation_time_utc string, "
             "order_id string, user_id string, printed_card_number string, is_loyalty boolean, "
             "currency string, lineitem_id string, item_category string, item_name string, "
             "item_price string, item_quantity int")


def item(rid, order, line, user="u1", ts="2023-07-14T15:43:14.394Z", price="10.00", qty=1,
         loyalty=False, app="Alltown Fresh", cat="Bowls", card=None):
    return (rid, app, "r1", ts, order, user, card, loyalty, "USD", line, cat, "Item", price, qty)


def test_line_revenue_is_item_price_not_price_times_qty(spark):
    df = spark.createDataFrame([item(1, "o1", "l1", price="1125.00", qty=500)], ITEM_COLS)
    clean, _ = t.silver_order_items(df)
    row = clean.first()
    assert float(row.line_revenue) == 1125.00
    assert float(row.unit_price) == 2.25
    assert row.is_bulk_order is True


def test_dev_app_removed_duplicates_dropped_and_bad_rows_quarantined(spark):
    rows = [item(1, "o1", "l1"), item(2, "o1", "l1"),                 # duplicate line item
            item(3, "o2", "l2", app="Alltown Fresh - DEVELOPMENT"),  # test order
            item(4, "o3", None)]                                     # missing key
    clean, quarantine = t.silver_order_items(spark.createDataFrame(rows, ITEM_COLS))
    assert [r.item_row_id for r in clean.collect()] == [2]
    assert quarantine.count() == 1


def test_order_date_uses_eastern_time(spark):
    df = spark.createDataFrame([item(1, "o1", "l1", ts="2024-02-21T02:52:35.366Z")], ITEM_COLS)
    row = t.silver_order_items(df)[0].first()
    assert row.order_date == date(2024, 2, 20) and row.order_hour == 21


def test_category_cleaning(spark):
    rows = [item(1, "o1", "l1", cat="Kid's"), item(2, "o2", "l2", cat="Bowls0"),
            item(3, "o3", "l3", cat="BBQ Plateshttps://example.com/x")]
    cats = sorted(r.item_category for r in t.silver_order_items(spark.createDataFrame(rows, ITEM_COLS))[0].collect())
    assert cats == ["BBQ Plates", "Bowls", "Kids"]


def test_options_dedupe_orphans_and_discount_flag(spark):
    opt_cols = ("option_row_id long, order_id string, lineitem_id string, option_group_name string, "
                "option_name string, option_price string, option_quantity int")
    opts = spark.createDataFrame([
        (1, "o1", "l1", "Veg", "Cilantro", "0", 1), (2, "o1", "l1", "Veg", "Cilantro", "0", 1),
        (3, "o1", "l1", "Promo", "10% off", "-1.50", 1), (4, "oX", "lX", "Veg", "Onion", "0", 1)], opt_cols)
    items = spark.createDataFrame([item(1, "o1", "l1")], ITEM_COLS)
    clean, quarantine = t.silver_order_item_options(opts, items)
    assert clean.count() == 2 and quarantine.count() == 1
    assert clean.filter("is_discount").count() == 1


def test_us_holidays_match_supplied_2023_file():
    h = t.us_holidays(2023)
    assert h[date(2023, 1, 2)] == "New Year's Day Observed"
    assert h[date(2023, 11, 23)] == "Thanksgiving Day"
    assert h[date(2023, 6, 19)] == "Juneteenth"
    assert len(h) == 12


def test_dim_date_covers_2020_to_2026(spark):
    d = t.build_dim_date(spark)
    assert d.count() == 2557
    assert d.filter("is_weekend").count() > 0


def test_scd2_creates_new_version_when_loyalty_changes(spark):
    rows = [item(1, "o1", "l1", ts="2023-01-01T15:00:00Z", loyalty=False),
            item(2, "o2", "l2", ts="2023-02-01T15:00:00Z", loyalty=True, card="1234567890"),
            item(3, "o3", "l3", ts="2023-03-01T15:00:00Z", loyalty=True, card="1234567890")]
    items, _ = t.silver_order_items(spark.createDataFrame(rows, ITEM_COLS))
    dim = t.dim_customer_scd2(items).orderBy("version").collect()
    assert [r.is_loyalty for r in dim] == [False, True]
    assert dim[1].is_current and not dim[0].is_current
    assert dim[1].printed_card_number == "****7890"


def test_daily_clv_accumulates_and_flags_churn(spark):
    rows = [item(1, "o1", "l1", ts="2023-01-10T15:00:00Z", price="20.00"),
            item(2, "o2", "l2", ts="2023-01-20T15:00:00Z", price="30.00")]
    items, _ = t.silver_order_items(spark.createDataFrame(rows, ITEM_COLS))
    dim_c = t.dim_customer_scd2(items)
    lines = t.fact_order_line(items, spark.createDataFrame([], "order_id string, lineitem_id string, option_amount decimal(12,2)"),
                              dim_c, t.dim_restaurant(items), t.dim_item(items))
    clv = t.customer_daily_clv(t.fact_order(lines), dim_c, "2023-01-10", "2023-03-10")
    by_day = {r.snapshot_date: r for r in clv.collect()}
    assert float(by_day[date(2023, 1, 15)].cumulative_revenue) == 20.0
    assert float(by_day[date(2023, 1, 20)].cumulative_revenue) == 50.0
    assert by_day[date(2023, 3, 10)].churn_flag is True          # 49 days since last order
    assert by_day[date(2023, 2, 1)].churn_flag is False
    assert len(by_day) == 60
