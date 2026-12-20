# GlobalPartners Business Analysis

A daily AWS data pipeline that turns restaurant order data into a per-customer, per-day **Customer Lifetime Value (CLV)** history, with RFM segmentation, churn signals, sales trends, loyalty impact, location performance and discount effectiveness, presented in Power BI.

**Constraints met:** SQL Server source · AWS services only · no new licenses (SQL Server Express on RDS) · no Snowflake/dbt · all transformation logic in PySpark · CI/CD through GitHub.

## Architecture

```
On-prem VPC (neighboring AZ)                                   Pipeline VPC
 SQL Server (RDS SQL Server Express) ── strongSwan EC2 ══ Site-to-Site VPN (IPsec) ══► virtual private gateway
        │
        ▼  Glue Workflow, scheduled trigger cron(30 15 * * ? *) UTC = 10:30 AM ET
 ① ingest_raw (Glue, JDBC over the VPN, job bookmarks) ──► S3 Raw (Parquet)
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
| `sql/sqlserver/` | `01` create database and tables · `02` load the CSVs (RDS S3 integration + `BULK INSERT`) |
| `data/seed/` | The three source files (gzip), loaded into the source by `scripts/load_source.sh` |
| `src/common/transforms.py` | All PySpark business logic (testable, no AWS calls) |
| `src/common/gp_io.py` | Glue arguments, Iceberg catalog setup, table writes |
| `src/glue_jobs/` | The 8 pipeline jobs |
| `infra/globalpartners-stack.yaml` | CloudFormation: KMS, S3, on-prem VPC (source SQL Server + strongSwan VPN device), Site-to-Site VPN, Secrets Manager, Glue jobs + workflow + triggers, Athena, Power BI gateway |
| `.github/workflows/ci-cd.yml` | GitHub Actions: lint + tests on PRs, deploy on merge |
| `tests/` | PySpark unit tests (run in CI) |
| `scripts/` | `init_repo.sh` (Git setup) · `deploy_demo.sh` · `load_source.sh` + `source_sql.py` (load the source) · `enable_powerbi_vm.sh` · `powerbi_vm_setup.sh` · `schedule_pause.sh` · `resume_demo.sh` · `teardown_demo.sh` |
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

This build is a portfolio demonstration, so the on-prem network is built in AWS: a VPC (`10.10.0.0/16`) in a neighboring Availability Zone holds the source SQL Server (Amazon RDS for SQL Server Express) and an Ubuntu EC2 instance running strongSwan as the on-prem VPN device. The Site-to-Site VPN between it and the pipeline VPC is live, and Glue reads the source through it. The three source files (`data/seed/*.csv.gz`) are loaded once by `scripts/load_source.sh`: the source pulls them from S3 with the RDS S3 integration and loads them with `BULK INSERT`.

```bash
git clone https://github.com/BarrWin/GlobalPartners_Business_Analysis.git
cd GlobalPartners_Business_Analysis && bash scripts/deploy_demo.sh
```

The script creates the artifacts bucket, uploads the code, deploys the stack (pipeline in the default VPC, on-prem VPC beside it), waits for the VPN tunnel, loads the source, runs the Glue workflow, backfills the daily CLV history, creates the Athena views and prints row counts.
Running cost while deployed: the source SQL Server (RDS SQL Server Express), the VPN connection, the strongSwan EC2 instance and its public IP, two VPC interface endpoints, and Glue/Athena per use. Remove everything with `bash scripts/teardown_demo.sh`.
To pause without deleting, `bash scripts/schedule_pause.sh 2026-12-16T23:30:00` stops the source SQL Server and the daily schedule at that Eastern time (EventBridge Scheduler); `bash scripts/resume_demo.sh` brings both back. AWS restarts a stopped RDS instance after 7 days.

## First deployment

1. **Artifacts bucket** (once): `aws s3 mb s3://globalpartners-artifacts-<account-id> --region us-east-1`
2. **Parameters:** copy `infra/parameters.example.json` to `infra/parameters.json` and fill in the pipeline VPC and its CIDR, the Glue subnet and AZ, route tables and the on-prem CIDR.
3. **Upload code and deploy:**
   ```bash
   cd src && zip -r ../common.zip common && cd ..
   aws s3 cp common.zip s3://<artifacts-bucket>/glue/common.zip
   aws s3 sync src/glue_jobs s3://<artifacts-bucket>/glue/jobs/
   aws cloudformation deploy --stack-name globalpartners \
     --template-file infra/globalpartners-stack.yaml \
     --capabilities CAPABILITY_NAMED_IAM --parameter-overrides file://infra/parameters.json
   ```
4. **VPN:** the strongSwan host configures its tunnel at boot from the VPN connection; wait until the VPC console shows a tunnel **UP**. With a real on-prem firewall instead, download its configuration from VPC console → Site-to-Site VPN connections.
5. **Source (on-prem SQL Server):** `bash scripts/load_source.sh` runs `sql/sqlserver/01` and `02` from the VPN host (on a real server, run them with sqlcmd).
6. **First run with history:** run the Glue workflow once, then run `gold_customer_daily_clv` once with `--mode backfill` to build every daily snapshot. Scheduled runs use `--mode daily`.
7. **Power BI:** open `dashboard/powerbi/globalpartners_dashboards.pbix` (connects through the `GlobalPartnersAthena` ODBC DSN), or rebuild it with `dashboard/powerbi/POWER_BI_BUILD_GUIDE.md`. A PDF of the six pages is in the same folder.

## CI/CD

`scripts/init_repo.sh <github-url>` creates the repository with author **BarrWin**, moves the workflow into `.github/workflows/` and pushes.
On every pull request, GitHub Actions runs lint and the PySpark unit tests; on merge to `main` it uploads the Glue code and deploys the CloudFormation stack through an OIDC role.
Repository settings needed: secret `AWS_DEPLOY_ROLE_ARN`, variable `ARTIFACTS_BUCKET`, environment `production`, and `infra/parameters.json` provided to the workflow.

## Failure reload

- Every Glue job retries twice before failing; a failure stops the triggers after it.
- `ingest_raw` job bookmarks commit only on success, so a re-run reads the same new rows again.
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
