# GlobalPartners Business Analysis

A daily AWS data pipeline that turns restaurant order data into a per-customer, per-day **Customer Lifetime Value (CLV)** history, with RFM segmentation, churn signals, sales trends, loyalty impact, location performance and discount effectiveness, presented in Power BI.

> **Design update v2.1 (pending SME approval):** the on-prem SQL Server becomes Amazon RDS for SQL Server Express in its own VPC in a neighboring Availability Zone, linked to the pipeline VPC by a live Site-to-Site VPN (strongSwan on EC2 as the on-prem VPN device). The Glue job `ingest_raw` reads it over the VPN through JDBC and lands Parquet in S3 Raw (renamed from Bronze). The RDS copy, SQL Server replication and the `seed_rds_source` job are removed; the source loads its CSVs with the RDS S3 integration and `BULK INSERT`. The diagram in `docs/architecture/` shows v2.1; the code and the rest of this README describe the deployed v2.0 until the change is built.

**Constraints met:** SQL Server source · AWS services only · no new licenses (SQL Server Express on RDS) · no Snowflake/dbt · all transformation logic in PySpark · CI/CD through GitHub.

## Architecture

```
On-prem SQL Server ──(transactional replication over Site-to-Site VPN)──► Amazon RDS for SQL Server
        │
        ▼  Glue Workflow, scheduled trigger cron(30 15 * * ? *) UTC = 10:30 AM ET
 ① ingest_bronze (Glue, JDBC, job bookmarks) ──► S3 Bronze (Parquet)
 ② silver_order_items │ silver_order_item_options │ silver_dim_date   (parallel)  ──► S3 Silver (Iceberg)
 ③ A gold_dimensions → B gold_facts → C gold_customer_daily_clv + D gold_aggregates ──► S3 Gold (Iceberg)
        │
        ▼
 Glue Data Catalog → Amazon Athena → Power BI gateway (EC2) → Power BI Service
```

Each step starts only when the previous one **SUCCEEDED** (Glue conditional triggers; the gold step waits for all three silver jobs). Full diagram: `docs/architecture/GlobalPartners_Architecture.drawio` (page 1 pipeline, page 2 data model).

## Source data

| Table | Records | Purpose |
|---|---|---|
| order_items | 203,519 | Line items: user, restaurant, loyalty flag, item, line total, quantity |
| order_item_options | 193,017 | Add-ons and modifiers; `option_price < 0` = discount |
| date_dim | 365 (2023) | Calendar, weekend and holiday flags |

## Repository layout

| Path | Contents |
|---|---|
| `sql/sqlserver/` | `01` create database and tables · `02` load the CSVs · `03` replication to RDS |
| `data/seed/` | The three source files (gzip), used by the demo seed job |
| `src/common/transforms.py` | All PySpark business logic (testable, no AWS calls) |
| `src/common/gp_io.py` | Glue arguments, Iceberg catalog setup, table writes |
| `src/glue_jobs/` | The 8 pipeline jobs + `seed_rds_source` (demo only) |
| `infra/globalpartners-stack.yaml` | CloudFormation: KMS, S3, VPN, RDS, Secrets Manager, Glue jobs + workflow + triggers, Athena, Power BI gateway |
| `.github/workflows/ci-cd.yml` | GitHub Actions: lint + tests on PRs, deploy on merge |
| `tests/` | PySpark unit tests (run in CI) |
| `scripts/` | `init_repo.sh` (Git setup) · `deploy_demo.sh` · `enable_powerbi_vm.sh` · `powerbi_vm_setup.sh` · `schedule_pause.sh` · `resume_demo.sh` · `teardown_demo.sh` |
| `notebooks/` | `profile_source_data.py` (Steps 1–2) · `validate_pipeline_logic.py` (pandas reference run on the real data) |
| `dashboard/powerbi/` | `globalpartners_dashboards.pbix` (six-page report) · `globalpartners_dashboards.pdf` (export of the six pages) · `globalpartners_theme.json` (blue, green, chalk gray, black) · Athena views · TMDL measures script · build guide · sample data |
| `docs/` | Requirements, data profiling report, architecture diagram |

## Business rules (approved by the SME)

- **Revenue:** `ITEM_PRICE` is already the line total, so line revenue = `ITEM_PRICE` (not × quantity). Net revenue = line revenue + paid add-ons − discounts.
- **Discounts:** an option with `option_price < 0`. The source currently has none; the rule stays so the discount page fills in automatically.
- **Calendar:** the supplied `date_dim` covers 2023 only; `silver_dim_date` builds 2020–2026 with the same columns and US holidays (matches all 12 supplied 2023 holidays).
- **Excluded or quarantined:** the test app "Alltown Fresh - DEVELOPMENT", duplicate option rows, orphan options, rows missing keys.
- **Guests** (no user_id) count toward sales metrics, not CLV, RFM or churn.
- **Business day** is Eastern time (America/New_York).
- **CLV:** historic = cumulative net revenue; projected = AOV × orders per month × 24-month lifespan (SME-approved 2026-12-14; job argument `--lifespan_months`).
- **Tiers:** top 20% High, middle 60% Medium, bottom 20% Low, per snapshot day.
- **RFM:** 12-month window, quintile scores 1–5. VIP = R, F, M ≥ 4 · New = 1 order and R ≥ 4 · Churn risk = R ≤ 2 and F ≤ 2 · otherwise Regular.
- **At risk:** more than 45 days since the last order.

## Demo deployment (AWS CloudShell, about 45 minutes)

This build is a portfolio demonstration, so the on-prem side uses example settings (on-prem range `10.10.0.0/16`, VPN device `203.0.113.10`). In the live demo the Site-to-Site VPN is created with these example settings but never connects (there is no real on-prem device), and the one-time Glue job `seed_rds_source` loads the three source files (`data/seed/*.csv.gz`) into RDS in place of replication. Everything after RDS runs exactly as designed.

```bash
git clone https://github.com/BarrWin/GlobalPartners_Business_Analysis.git
cd GlobalPartners_Business_Analysis && bash scripts/deploy_demo.sh
```

The script creates the artifacts bucket, uploads the code and seed data, deploys the stack in the default VPC, seeds RDS, runs the Glue workflow, backfills the daily CLV history, creates the Athena views and prints row counts.
Running cost while deployed: RDS (SQL Server Express), the VPN connection (billed hourly even while down), two VPC interface endpoints, and Glue/Athena per use. Remove everything with `bash scripts/teardown_demo.sh`.
To pause without deleting, `bash scripts/schedule_pause.sh 2026-12-16T23:30:00` stops RDS and the daily schedule at that Eastern time (EventBridge Scheduler); `bash scripts/resume_demo.sh` brings both back. AWS restarts a stopped RDS instance after 7 days.

## First deployment

1. **Artifacts bucket** (once): `aws s3 mb s3://globalpartners-artifacts-<account-id> --region us-east-1`
2. **Parameters:** copy `infra/parameters.example.json` to `infra/parameters.json` and fill in VPC, subnets, route tables, on-prem CIDR and VPN public IP.
3. **Upload code and deploy:**
   ```bash
   cd src && zip -r ../common.zip common && cd ..
   aws s3 cp common.zip s3://<artifacts-bucket>/glue/common.zip
   aws s3 sync src/glue_jobs s3://<artifacts-bucket>/glue/jobs/
   aws cloudformation deploy --stack-name globalpartners \
     --template-file infra/globalpartners-stack.yaml \
     --capabilities CAPABILITY_NAMED_IAM --parameter-overrides file://infra/parameters.json
   ```
4. **VPN:** download the VPN device configuration (VPC console → Site-to-Site VPN connections) and apply it on the on-prem firewall.
5. **Source and replication (on-prem SQL Server):** run `sql/sqlserver/01` and `02`; create an empty `GlobalPartnersDB` on RDS; put the RDS endpoint (stack output `RdsEndpoint`) in `03` and run it.
6. **First run with history:** run the Glue workflow once, then run `gold_customer_daily_clv` once with `--mode backfill` to build every daily snapshot. Scheduled runs use `--mode daily`.
7. **Power BI:** open `dashboard/powerbi/globalpartners_dashboards.pbix` (connects through the `GlobalPartnersAthena` ODBC DSN), or rebuild it with `dashboard/powerbi/POWER_BI_BUILD_GUIDE.md`. A PDF of the six pages is in the same folder.

## CI/CD

`scripts/init_repo.sh <github-url>` creates the repository with author **BarrWin**, moves the workflow into `.github/workflows/` and pushes.
On every pull request, GitHub Actions runs lint and the PySpark unit tests; on merge to `main` it uploads the Glue code and deploys the CloudFormation stack through an OIDC role.
Repository settings needed: secret `AWS_DEPLOY_ROLE_ARN`, variable `ARTIFACTS_BUCKET`, environment `production`, and `infra/parameters.json` provided to the workflow.

## Failure reload

- Every Glue job retries twice before failing; a failure stops the triggers after it.
- `ingest_bronze` job bookmarks commit only on success, so a re-run reads the same new rows again.
- Silver and Gold jobs rebuild or overwrite their partitions, so re-running gives the same result.
- To reload a failed day: Glue console → Workflows → the failed run → **Resume** (re-runs the failed job and everything after it).

## Local checks

```bash
python notebooks/profile_source_data.py        # Steps 1-2 profiling
python notebooks/validate_pipeline_logic.py    # business rules on the real data (pandas)
pip install -r requirements-dev.txt && pytest -q tests   # PySpark unit tests (needs Java 17)
```

## Status

| Step | Status |
|---|---|
| 1 Download and verify data | Done |
| 2 Initial analysis | Done — `docs/data_profiling_report.md` |
| 3 Architecture + SME approval | Done — v2.0 approved 2026-12-14 |
| 4 Pipeline | Deployed to AWS 2026-12-14: all 8 workflow jobs succeeded; CLV backfill built 10.8M customer-day rows |
| 5 Metrics | Implemented in gold jobs C and D |
| 6 Dashboard | Done — six Power BI pages (Customer segments, Churn risk, Sales trends, Loyalty impact, Location performance, Pricing and discounts) built on the EC2 gateway against Athena; `.pbix` and PDF in `dashboard/powerbi/` |
