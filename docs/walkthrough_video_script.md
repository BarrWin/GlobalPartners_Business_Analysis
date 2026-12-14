# Walkthrough video — script (about 10 minutes)

Record your screen with narration. Times are targets.

| Time | Show on screen | Say |
|---|---|---|
| 0:00–0:45 | README (top) | The goal: a daily, per-customer view of Customer Lifetime Value, plus segmentation, churn, sales, loyalty, location and discount insights. Constraints: SQL Server source, AWS only, no new licenses, no Snowflake or dbt, PySpark for all logic, GitHub CI/CD. |
| 0:45–2:00 | `docs/data_profiling_report.md` | Steps 1–2: all files complete. Three findings changed the design and were approved by the SME: ITEM_PRICE is already the line total (revenue is $1.86M, not $9.92M); there are no negative option prices, so no discounts yet; date_dim covers only 2023, so the pipeline builds a 2020–2026 calendar. Also: guest orders, test-app orders, duplicate options. |
| 2:00–3:30 | draw.io page 1 | Architecture: on-prem SQL Server replicates to RDS over the VPN. At 10:30 AM ET a Glue scheduled trigger starts ingestion; conditional triggers run three silver jobs in parallel, then gold A → B → C and D. Iceberg tables in S3, Athena, Power BI through a gateway. Why: everything bills only while running except RDS, VPN and gateway; Glue triggers need no extra services. |
| 3:30–4:15 | draw.io page 2 | Data model: star schema around `fact_customer_daily_clv` — one row per customer per day, so CLV can be traced over time; customer dimension is SCD Type 2 because 2,780 customers changed loyalty status. |
| 4:15–6:00 | `src/common/transforms.py`, one job script | Business rules in one testable module; job scripts only read and write. Walk through revenue, de-duplication, Eastern business day, SCD2, the daily CLV window logic (cumulative, 12-month rolling), RFM quintiles, churn flag. |
| 6:00–6:45 | `infra/globalpartners-stack.yaml`, Glue workflow section | Infrastructure as code: KMS encryption everywhere, Secrets Manager for credentials, the workflow and its five triggers. Failure reload: retries, bookmarks that commit only on success, idempotent writes, Resume in the console. |
| 6:45–7:30 | `github_workflows/ci-cd.yml`, `tests/` | CI/CD: lint and PySpark tests on every PR; on merge, upload code and deploy the stack through an OIDC role. |
| 7:30–9:30 | Power BI report, six pages | Segmentation (tiers, RFM heatmap, CLV over time) · Churn (17,618 of 20,059 customers lapsed 45+ days — win-back is the biggest lever) · Sales (revenue up every year, Sandwiches and Breakfast lead, 11 AM peak) · Loyalty (members CLV $161 vs $54, 11.8 vs 3.6 orders) · Locations (top 5 of 27 earn 54%) · Discounts (rule ready, no discounts in the data yet). |
| 9:30–10:00 | README status table | Summary and next steps: SME re-approval of v2.0, confirm CLV lifespan, deploy, schedule Power BI refresh. |
