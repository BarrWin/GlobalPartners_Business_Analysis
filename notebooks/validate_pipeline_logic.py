"""
Reference run of the pipeline logic in pandas, on the local CSVs.

Mirrors src/common/transforms.py step by step so the business rules can be
checked on the real data without a Spark cluster. It writes the Gold tables
(CLV as month-end + latest snapshots) to data/processed/ for checking and for
prototyping the Power BI report offline.

Run:  python notebooks/validate_pipeline_logic.py
"""
import os
import numpy as np
import pandas as pd

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
RAW, OUT = os.path.join(ROOT, "data", "raw"), os.path.join(ROOT, "data", "processed")
os.makedirs(OUT, exist_ok=True)
TZ, CHURN_DAYS, LOOKBACK, LIFESPAN = "America/New_York", 45, 365, 24.0

# ---------------------------------------------------------------- bronze (as replicated)
oi = pd.read_csv(f"{RAW}/order_items.csv", dtype=str, keep_default_na=False)
oi.columns = oi.columns.str.lower()
oi["item_row_id"] = np.arange(1, len(oi) + 1)
oo = pd.read_csv(f"{RAW}/order_item_options.csv", dtype=str, keep_default_na=False)
oo.columns = oo.columns.str.lower()
oo["option_row_id"] = np.arange(1, len(oo) + 1)
oi = oi.replace("", np.nan)
oo = oo.replace("", np.nan)

# ---------------------------------------------------------------- silver order_items
bad = oi.lineitem_id.isna() | oi.order_id.isna() | oi.creation_time_utc.isna()
q_items = oi[bad]
it = oi[~bad]
it = it[~it.app_name.str.upper().str.contains("DEVELOPMENT")]
it = it.sort_values("item_row_id", ascending=False).drop_duplicates("lineitem_id")
ts = pd.to_datetime(it.creation_time_utc, format="ISO8601", utc=True)
local = ts.dt.tz_convert(TZ)
cat = (it.item_category.fillna("").str.strip()
       .str.replace(r"https?://\S+", "", regex=True).str.replace(r"\d+$", "", regex=True)
       .str.replace(r"\s{2,}", " ", regex=True).str.strip())
cat = cat.where(~cat.str.lower().isin(["kid's", "kids", "kid's meals", "kids meals"]), "Kids")
cat = cat.where(cat != "", "Uncategorized")
it = it.assign(creation_time_utc=ts, order_date=local.dt.date, order_hour=local.dt.hour,
               item_quantity=it.item_quantity.astype(int), line_revenue=it.item_price.astype(float),
               item_category=cat, is_loyalty=it.is_loyalty.eq("TRUE"), is_guest=it.user_id.isna())
it["is_bulk_order"] = it.item_quantity >= 20

# ---------------------------------------------------------------- silver options
keys = ["order_id", "lineitem_id", "option_group_name", "option_name", "option_price", "option_quantity"]
op = oo.sort_values("option_row_id").drop_duplicates(keys)
src_keys = oi[["order_id", "lineitem_id"]].dropna().drop_duplicates()
op = op.merge(src_keys.assign(_has=True), on=["order_id", "lineitem_id"], how="left")
q_opts = op[op._has.isna()]
op = op[op._has.notna()].copy()
op["option_amount"] = op.option_price.astype(float) * op.option_quantity.fillna("1").astype(int)

# ---------------------------------------------------------------- gold facts
agg = op.groupby(["order_id", "lineitem_id"]).agg(
    option_revenue=("option_amount", lambda s: s[s > 0].sum()),
    discount_amount=("option_amount", lambda s: -s[s < 0].sum())).reset_index()
fl = it.merge(agg, on=["order_id", "lineitem_id"], how="left").fillna({"option_revenue": 0, "discount_amount": 0})
fl["gross_revenue"] = fl.line_revenue + fl.option_revenue
fl["net_revenue"] = fl.gross_revenue - fl.discount_amount
fl["is_discounted"] = fl.discount_amount > 0
fo = fl.groupby("order_id").agg(date_key=("order_date", "first"), order_hour=("order_hour", "first"),
                                user_id=("user_id", "first"), restaurant_id=("restaurant_id", "first"),
                                is_loyalty=("is_loyalty", "first"), net_revenue=("net_revenue", "sum"),
                                gross_revenue=("gross_revenue", "sum"), discount_amount=("discount_amount", "sum"),
                                is_discounted=("is_discounted", "max"), lines=("lineitem_id", "count")).reset_index()
fo["date_key"] = pd.to_datetime(fo.date_key)

# ---------------------------------------------------------------- gold dim_customer (SCD2) check
o_c = fo[fo.user_id.notna()].sort_values(["user_id", "date_key", "order_id"])
chg = o_c.is_loyalty != o_c.groupby("user_id").is_loyalty.shift()
versions = chg.groupby(o_c.user_id).sum()

# ---------------------------------------------------------------- gold CLV snapshots
def clv_snapshot(snap):
    snap = pd.Timestamp(snap)
    o = o_c[o_c.date_key <= snap]
    g = o.groupby("user_id")
    s = pd.DataFrame({
        "first_order_date": g.date_key.min(), "last_order_date": g.date_key.max(),
        "cumulative_orders": g.order_id.nunique(), "cumulative_revenue": g.net_revenue.sum()})
    in12 = o[o.date_key > snap - pd.Timedelta(days=LOOKBACK)].groupby("user_id")
    prev = o[(o.date_key <= snap - pd.Timedelta(days=LOOKBACK)) &
             (o.date_key > snap - pd.Timedelta(days=2 * LOOKBACK))].groupby("user_id")
    s["orders_12m"] = in12.order_id.nunique().reindex(s.index).fillna(0)
    s["revenue_12m"] = in12.net_revenue.sum().reindex(s.index).fillna(0)
    s["revenue_prev_12m"] = prev.net_revenue.sum().reindex(s.index).fillna(0)
    s["is_loyalty"] = o.groupby("user_id").is_loyalty.last()
    s["snapshot_date"] = snap
    s["recency_days"] = (snap - s.last_order_date).dt.days
    s["days_since_first_order"] = (snap - s.first_order_date).dt.days
    s["avg_order_value"] = s.cumulative_revenue / s.cumulative_orders
    months = np.maximum(s.days_since_first_order / 30.44, 1.0)
    s["orders_per_month"] = s.cumulative_orders / months
    s["predicted_clv"] = s.avg_order_value * s.orders_per_month * LIFESPAN
    s["avg_gap_days"] = np.where(s.cumulative_orders > 1,
                                 (s.last_order_date - s.first_order_date).dt.days / (s.cumulative_orders - 1), np.nan)
    s["spend_change_pct"] = np.where(s.revenue_prev_12m > 0,
                                     (s.revenue_12m - s.revenue_prev_12m) / s.revenue_prev_12m * 100, np.nan)
    s["churn_flag"] = s.recency_days > CHURN_DAYS
    n = len(s)
    s["clv_percentile"] = (s.cumulative_revenue.rank(method="min") - 1) / max(n - 1, 1)
    s["clv_tier"] = np.select([s.clv_percentile >= 0.8, s.clv_percentile < 0.2], ["High", "Low"], "Medium")
    ntile = lambda key: (np.argsort(np.argsort(key, kind="stable"), kind="stable") * 5 // n) + 1
    s["r_score"] = ntile(-s.recency_days.values)
    s["f_score"] = ntile(s.orders_12m.values + s.cumulative_orders.values / 1e6)
    s["m_score"] = ntile(s.revenue_12m.values + s.cumulative_revenue.values / 1e9)
    s["rfm_segment"] = np.select(
        [(s.r_score >= 4) & (s.f_score >= 4) & (s.m_score >= 4),
         (s.cumulative_orders == 1) & (s.r_score >= 4),
         (s.r_score <= 2) & (s.f_score <= 2)], ["VIP", "New", "Churn risk"], "Regular")
    return s.reset_index()

end = fo.date_key.max()
snaps = list(pd.date_range("2020-05-31", end, freq="ME")) + [end]
clv = pd.concat([clv_snapshot(d) for d in snaps], ignore_index=True)

# ---------------------------------------------------------------- gold aggregates
fo["month"] = fo.date_key.dt.to_period("M").dt.to_timestamp()
fl["date_key"] = pd.to_datetime(fl.order_date)
sales = (fl.groupby(["date_key", "restaurant_id", "item_category", "order_hour"])
         .agg(orders=("order_id", "nunique"), items=("item_quantity", "sum"),
              gross_revenue=("gross_revenue", "sum"), net_revenue=("net_revenue", "sum")).reset_index())
cm = fo[fo.user_id.notna()][["restaurant_id", "month", "user_id"]].drop_duplicates()
prev = cm.assign(month=cm.month + pd.offsets.MonthBegin(1), _p=1)
ret = cm.merge(prev, on=["restaurant_id", "month", "user_id"], how="left").groupby(["restaurant_id", "month"]) \
        .agg(customers=("user_id", "count"), returning_customers=("_p", "sum")).reset_index()
loc = (fo.groupby(["restaurant_id", "month"]).agg(orders=("order_id", "nunique"), net_revenue=("net_revenue", "sum"),
                                                   trading_days=("date_key", "nunique")).reset_index()
       .merge(ret, on=["restaurant_id", "month"], how="left"))
loc["avg_order_value"] = loc.net_revenue / loc.orders
loc["orders_per_day"] = loc.orders / loc.trading_days
loc["retention_rate"] = loc.returning_customers / loc.customers
loc["revenue_rank"] = loc.groupby("month").net_revenue.rank(ascending=False, method="min")
pc = (fo[fo.user_id.notna()].groupby(["month", "is_loyalty", "user_id"])
      .agg(n=("order_id", "nunique"), rev=("net_revenue", "sum")).reset_index())
loy = pc.groupby(["month", "is_loyalty"]).agg(customers=("user_id", "count"), orders=("n", "sum"),
                                              net_revenue=("rev", "sum"),
                                              repeat_customers=("n", lambda s: (s >= 2).sum())).reset_index()
loy["avg_spend_per_customer"] = loy.net_revenue / loy.customers
loy["avg_order_value"] = loy.net_revenue / loy.orders
loy["repeat_rate"] = loy.repeat_customers / loy.customers
disc = (fo.groupby(["date_key", "restaurant_id", "is_discounted"])
        .agg(orders=("order_id", "nunique"), gross_revenue=("gross_revenue", "sum"),
             discount_amount=("discount_amount", "sum"), net_revenue=("net_revenue", "sum")).reset_index())

for name, df in {"fact_order": fo, "fact_customer_clv_monthly": clv, "agg_sales_daily": sales,
                 "agg_location_performance": loc, "agg_loyalty_comparison": loy,
                 "agg_discount_effectiveness": disc}.items():
    df.to_csv(f"{OUT}/{name}.csv", index=False)

# ---------------------------------------------------------------- checks
latest = clv[clv.snapshot_date == end]
checks = {
    "bronze order_items rows": len(oi), "quarantined line items": len(q_items),
    "test-app lines removed": int(oi.app_name.str.upper().str.contains("DEVELOPMENT", na=False).sum()),
    "silver order lines": len(it), "silver options (after dedupe/orphans)": len(op),
    "duplicate option rows removed": len(oo) - len(op) - len(q_opts), "orphan options quarantined": len(q_opts),
    "orders": fo.order_id.nunique(), "known customers": o_c.user_id.nunique(),
    "customers with >1 loyalty version": int((versions > 1).sum()),
    "net revenue (all)": round(fl.net_revenue.sum(), 2),
    "net revenue if price x qty (wrong)": round((it.line_revenue * it.item_quantity).sum(), 2),
    "discounted orders": int(fo.is_discounted.sum()), "latest snapshot date": str(end.date()),
    "latest snapshot customers": len(latest),
    "latest: CLV tier counts": latest.clv_tier.value_counts().to_dict(),
    "latest: RFM segments": latest.rfm_segment.value_counts().to_dict(),
    "latest: at-risk (>45 days)": int(latest.churn_flag.sum()),
}
for k, v in checks.items():
    print(f"{k:42s} {v}")
assert abs(fl.net_revenue.sum() - fo.net_revenue.sum()) < 0.01, "line and order revenue disagree"
assert latest.cumulative_revenue.sum() <= fo[fo.user_id.notna()].net_revenue.sum() + 0.01
assert set(latest.clv_tier) <= {"High", "Medium", "Low"}
print("all checks passed")
