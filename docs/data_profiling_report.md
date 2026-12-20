# Data Profiling Report — Steps 1 & 2

Source files: `data/raw/order_items.csv`, `data/raw/order_item_options.csv`, `data/raw/date_dim.csv`
Script: `notebooks/profile_source_data.py`
Profiled: 2026-12-01

## Step 1 — Integrity check

| File | Rows | Expected | Columns | Parse errors | Result |
|---|---|---|---|---|---|
| order_items.csv | 203,519 | 203,519 | 13 | 0 (timestamps need ISO-8601 parsing; 187 have no milliseconds) | OK |
| order_item_options.csv | 193,017 | 193,017 | 6 | 0 | OK |
| date_dim.csv | 365 | — | 8 | 0 (date_key is `DD-MM-YYYY`) | OK, but covers 2023 only |

All files are complete and readable. No corrupt rows.

## Step 2 — Schema, keys and relationships

- `order_items`: grain = one line item. `LINEITEM_ID` is unique (203,518 non-blank + 1 blank). 131,328 orders, 28 restaurants, 20,174 known customers, 3 apps, 1 currency (USD).
- Each order has exactly one user, restaurant, timestamp and loyalty flag → order header columns are consistent.
- `order_item_options` joins to `order_items` on `ORDER_ID + LINEITEM_ID`. 102,697 line items have options. 28 option rows have no matching line item (orphans).
- `date_dim` joins on `DATE(CREATION_TIME_UTC)`; its `week` matches ISO week numbering.
- Orders span **2020-04-21 → 2024-02-21** (2020: 8,186 · 2021: 26,790 · 2022: 37,490 · 2023: 52,640 · 2024: 6,222 orders).

## Data quality findings and how the pipeline handles them

| # | Finding | Impact | Handling in the silver jobs (raw → silver) |
|---|---|---|---|
| 1 | **ITEM_PRICE is the line total, not the unit price.** For 12,234 of 13,634 multi-quantity rows, price ≈ quantity × the item's single-unit price (e.g. 500 × Espresso Double = $1,125). | Revenue would be massively overstated if multiplied by quantity | Line revenue = `ITEM_PRICE`; unit price = `ITEM_PRICE / ITEM_QUANTITY` |
| 2 | **No negative OPTION_PRICE values** (min = 0). The brief's rule "option_price < 0 = discount" finds 0 discounted orders. | Discount dashboard cannot be built as specified | SME decision (2026-12-01): keep the `option_price < 0` rule; dashboard shows zero discounts until negative prices appear |
| 3 | **date_dim covers 2023 only**; 122,855 order lines fall outside it. | Most history would lose calendar attributes | Generate `dim_date` in PySpark for 2020-01-01 → 2026-12-31, using the same columns and US holiday names; keep the supplied 2023 rows as the reference |
| 4 | 17,808 lines (12,669 orders) have no `USER_ID` (guest orders). | Cannot be tied to a customer | Kept for sales, location and discount metrics; excluded from CLV, RFM and churn |
| 5 | 2,783 customers appear as both loyalty and non-loyalty over time. | Loyalty status changes | `dim_customer` is SCD Type 2; loyalty comparison uses the flag on each order |
| 6 | `IS_LOYALTY = TRUE` exactly when `PRINTED_CARD_NUMBER` is present. | Consistent | Card number masked in silver |
| 7 | 826 lines from app **"Alltown Fresh - DEVELOPMENT"** (test orders, incl. a $1,001 item). | Test data in production | Excluded |
| 8 | 2,299 exact duplicate option rows; repeat counts do not match item quantity. | Double-counted add-on revenue | De-duplicated |
| 9 | 28 orphan option rows; 1 line item with blank LINEITEM_ID / name / category and quantity 0. | Unjoinable | Quarantined |
| 10 | Messy categories: `Kids` vs `Kid's`, `Bowls0`, a category containing a URL (`BBQ Plateshttps://…`, 70 rows). 46 raw categories. | Splits category trends | Cleaning map in silver (trim, strip URLs/trailing digits, merge spelling variants) |
| 11 | Large catering-style lines (e.g. 500 × Korean Kimchi = $5,000; 300 × Chili Chicken Bowl). 156 zero-price lines. | Skew averages | Kept (real orders); flagged `is_bulk_order` when quantity ≥ 20 so dashboards can filter |
| 12 | OPTION_QUANTITY is always 1; 16 distinct option prices ($0–$8). | — | Option revenue = sum of OPTION_PRICE |

## Key columns for joins and insights

| Purpose | Columns |
|---|---|
| Joins | ORDER_ID, LINEITEM_ID, DATE(CREATION_TIME_UTC) → date_key |
| Customer (CLV, RFM, churn) | USER_ID, CREATION_TIME_UTC, ITEM_PRICE, OPTION_PRICE |
| Loyalty | IS_LOYALTY, PRINTED_CARD_NUMBER |
| Location | RESTAURANT_ID |
| Product / trends | ITEM_CATEGORY, ITEM_NAME, hour of CREATION_TIME_UTC |
| Channel | APP_NAME |
