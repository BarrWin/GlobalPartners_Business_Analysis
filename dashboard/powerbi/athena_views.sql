-- ====================================================================
-- GlobalPartners - Athena views for Power BI (run once in the
-- globalpartners-analytics workgroup, database gp_gold).
-- Each Power BI page imports one small view.
-- ====================================================================

-- Latest CLV snapshot: one row per customer (Customer Segmentation, Churn Risk)
CREATE OR REPLACE VIEW gp_gold.v_customer_clv_latest AS
SELECT c.*
FROM gp_gold.fact_customer_daily_clv c
WHERE c.snapshot_date = (SELECT max(snapshot_date) FROM gp_gold.fact_customer_daily_clv);

-- How CLV evolves: month-end snapshots (plus the latest day) by tier, segment and loyalty
CREATE OR REPLACE VIEW gp_gold.v_clv_segment_trend_monthly AS
SELECT snapshot_date, clv_tier, rfm_segment, is_loyalty,
       count(*)                          AS customers,
       avg(cumulative_revenue)           AS avg_clv,
       sum(cumulative_revenue)           AS total_clv,
       sum(CASE WHEN churn_flag THEN 1 ELSE 0 END) AS at_risk,
       avg(recency_days)                 AS avg_recency_days
FROM gp_gold.fact_customer_daily_clv
WHERE snapshot_date = last_day_of_month(snapshot_date)
   OR snapshot_date = (SELECT max(snapshot_date) FROM gp_gold.fact_customer_daily_clv)
GROUP BY 1, 2, 3, 4;

-- Daily CLV path for one customer at a time (drill-through page)
CREATE OR REPLACE VIEW gp_gold.v_customer_clv_daily AS
SELECT snapshot_date, user_id, cumulative_revenue, predicted_clv, clv_tier, rfm_segment,
       recency_days, churn_flag, is_loyalty
FROM gp_gold.fact_customer_daily_clv;

-- Sales trends with calendar attributes (Sales Trends & Seasonality)
CREATE OR REPLACE VIEW gp_gold.v_sales_daily AS
SELECT s.*, d.year, d.month, d.week, d.day_of_week, d.is_weekend, d.is_holiday, d.holiday_name
FROM gp_gold.agg_sales_daily s
JOIN gp_gold.dim_date d ON d.date_key = s.date_key;

-- Pass-through views keep Power BI pointed at stable names
CREATE OR REPLACE VIEW gp_gold.v_location_performance  AS SELECT * FROM gp_gold.agg_location_performance;
CREATE OR REPLACE VIEW gp_gold.v_loyalty_comparison    AS SELECT * FROM gp_gold.agg_loyalty_comparison;
CREATE OR REPLACE VIEW gp_gold.v_discount_effectiveness AS SELECT * FROM gp_gold.agg_discount_effectiveness;
