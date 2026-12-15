# Power BI build guide — GlobalPartners dashboards

Six report pages, one per question in the brief. Each page imports one small Athena view (Import mode), so refreshes are fast and Athena scans stay small.

## 1. Connect

**Option A — prototype now (no AWS needed).** In Power BI Desktop: *Get data → Text/CSV* and load every file in `dashboard/powerbi/sample_data/`. These files are real pipeline output computed from the source CSVs (see `notebooks/validate_pipeline_logic.py`). Build the report, then swap the sources in step B.

**Option B — production (Athena).**
1. Install the Amazon Athena ODBC driver (2.x) on your PC and on the Power BI gateway EC2 instance.
2. Create a **System DSN** named `GlobalPartnersAthena`: region `us-east-1`, workgroup `globalpartners-analytics`, catalog `AwsDataCatalog`, database `gp_gold`. On the gateway, use authentication *Instance Profile* (the EC2 role from the CloudFormation stack); on your PC, use your AWS profile.
3. Run `dashboard/powerbi/athena_views.sql` once in the Athena console.
4. Power BI Desktop → *Get data → Amazon Athena* → DSN `GlobalPartnersAthena` → **Import** → select the `v_*` views.
5. Publish to the Power BI Service, map the dataset to the gateway's `GlobalPartnersAthena` DSN and schedule refresh at **12:00 PM ET** (the Glue workflow starts at 10:30 AM ET).

| Power BI table | Athena view | Sample file |
|---|---|---|
| CustomerCLV | v_customer_clv_latest | customer_clv_latest.csv |
| CLVTrend | v_clv_segment_trend_monthly | clv_segment_trend_monthly.csv |
| Sales | v_sales_daily | agg_sales_daily.csv |
| Locations | v_location_performance | agg_location_performance.csv |
| Loyalty | v_loyalty_comparison | agg_loyalty_comparison.csv |
| Discounts | v_discount_effectiveness | agg_discount_effectiveness.csv |

## 2. Model

**Fast path:** load the six `v_*` views, then open **TMDL view**, paste `dashboard/powerbi/model_script.tmdl` and click **Apply**. It creates the `Calendar` table, the five relationships and every measure below in one step.

### Manual path

- Create a `Calendar` table (DAX: `Calendar = CALENDAR(DATE(2020,1,1), DATE(2026,12,31))`, add Year, Month, MonthStart columns) and relate `Calendar[Date]` 1→* to `Sales[date_key]`, `Discounts[date_key]`, `Locations[month]`, `Loyalty[month]` and `CLVTrend[snapshot_date]`.
- Create a `Location` table: `Location = DISTINCT(UNION(VALUES(Sales[restaurant_id]), VALUES(Locations[restaurant_id])))` and relate it 1→* to Sales, Locations and Discounts on `restaurant_id`.
- Set `is_loyalty` columns to display as "Member" / "Non-member" (Modeling → column → Data category text via a calculated column: `Loyalty Status = IF([is_loyalty], "Member", "Non-member")`).

## 3. DAX measures (create in a `_Measures` table)

```
Net Revenue        = SUM(Sales[net_revenue])
Orders             = SUM(Sales[orders])
Avg Order Value    = DIVIDE([Net Revenue], [Orders])
Customers          = COUNTROWS(CustomerCLV)
Avg CLV            = AVERAGE(CustomerCLV[cumulative_revenue])
Total CLV          = SUM(CustomerCLV[cumulative_revenue])
Avg Predicted CLV  = AVERAGE(CustomerCLV[predicted_clv])
At-Risk Customers  = CALCULATE([Customers], CustomerCLV[churn_flag] = TRUE())
At-Risk %          = DIVIDE([At-Risk Customers], [Customers])
Revenue YoY %      = VAR prev = CALCULATE([Net Revenue], SAMEPERIODLASTYEAR('Calendar'[Date]))
                     RETURN DIVIDE([Net Revenue] - prev, prev)
Loc Revenue        = SUM(Locations[net_revenue])
Loc Retention      = DIVIDE(SUM(Locations[returning_customers]), SUM(Locations[customers]))
Loyal Repeat Rate  = DIVIDE(SUM(Loyalty[repeat_customers]), SUM(Loyalty[customers]))
Loyal Avg Spend    = DIVIDE(SUM(Loyalty[net_revenue]), SUM(Loyalty[customers]))
Discount Amount    = SUM(Discounts[discount_amount])
Discounted Orders  = CALCULATE(SUM(Discounts[orders]), Discounts[is_discounted] = TRUE())
Discount Rate      = DIVIDE([Discount Amount], SUM(Discounts[gross_revenue]))
```

## 4. Pages

Use one theme across pages; slicers for date range and location sit in the same top-left position on every page.

| # | Page | Visuals | Slicers |
|---|---|---|---|
| 1 | **Customer Segmentation** | KPI cards: Customers, Avg CLV, % High tier · bar: customers by `rfm_segment` · matrix heatmap: `r_score` × `f_score` (value = Customers) · donut-free stacked bar: `clv_tier` by Loyalty Status · line from CLVTrend: Avg CLV by `snapshot_date` per `clv_tier` (shows how CLV evolves) | Loyalty Status, CLV tier |
| 2 | **Churn Risk Indicators** | KPI cards: At-Risk Customers, At-Risk % · histogram (binned column) of `recency_days` · line from CLVTrend: at_risk over time · scatter: `recency_days` × `cumulative_revenue` · table: top 50 at-risk customers by CLV with `spend_change_pct`, `avg_gap_days` | RFM segment, Loyalty Status |
| 3 | **Sales Trends & Seasonality** | line: Net Revenue by month (+ Revenue YoY %) · column: revenue by `item_category` · column: revenue by `order_hour` · column: holiday vs non-holiday and weekend vs weekday Avg daily revenue | Year, Location, Category |
| 4 | **Loyalty Program Impact** | clustered column: Loyal Avg Spend, Avg Order Value and Loyal Repeat Rate, Member vs Non-member · line: repeat rate by month per status · KPI from CustomerCLV: Avg CLV Member vs Non-member | Year |
| 5 | **Location Performance** | bar: Loc Revenue by location (ranked) · table: revenue, AOV, orders_per_day, Loc Retention, revenue_rank · line: monthly revenue for the top 5 | Month range |
| 6 | **Pricing & Discount Effectiveness** | KPI: Discounted Orders, Discount Amount, Discount Rate · line: gross vs net revenue over time · column: orders discounted vs full price. Add a text box: *"No discounts are recorded in the source (no negative option prices). The SME approved keeping the rule; this page fills in automatically when discounts appear."* | Location |

Save the report as a **Power BI Project (.pbip)** (File → Save as → Power BI project) inside `dashboard/powerbi/` so the report definition is versioned in Git.

## 5. Findings to call out (from the validated sample data, as of 2024-02-20)

- Net revenue is **$1.86M** across **130,587 orders**; average order value **$14.22**. Using price × quantity would have overstated revenue at **$9.92M**.
- Revenue grew every full year: $398K (2021) → $511K (2022) → $743K (2023).
- **Loyalty members** (5,654) have an average CLV of **$161** vs **$54** for non-members, with **11.8** vs **3.6** orders each — though their average order is smaller ($13.94 vs $16.39). Members bring 22.6% of revenue.
- **Top 5 of 27 locations** earn **54%** of revenue.
- Sandwiches ($644K) and Breakfast ($546K) are the largest categories; **11 AM** is the peak hour.
- 17,618 of 20,059 known customers have not ordered in 45+ days at the latest snapshot — most of the base is lapsed, so win-back is the biggest lever.
