/* =====================================================================
   GlobalPartners - source database (the on-prem SQL Server)
   Step 1 of 2: create the database and the three source tables.

   In this build the on-prem server is Amazon RDS for SQL Server Express in its
   own VPC in a neighboring Availability Zone. scripts/load_source.sh runs this
   file from the on-prem VPN host; on a real server use SSMS or sqlcmd:
       sqlcmd -S <server> -E -i 01_create_database_and_tables.sql

   Notes
   - Surrogate keys (item_row_id, option_row_id) only ever grow, so the Glue
     job ingest_raw uses them as job bookmarks to read only new rows.
   - Source values are stored as delivered. Cleaning (line totals,
     duplicates, test app, categories) happens in the Glue silver jobs,
     so the source stays an exact copy of the business system.
   ===================================================================== */

IF DB_ID(N'GlobalPartnersDB') IS NULL
    CREATE DATABASE GlobalPartnersDB;
GO

USE GlobalPartnersDB;
GO

/* ---------------------------------------------------------------------
   order_items - one row per item in an order (203,519 rows)
   ITEM_PRICE is the LINE TOTAL (quantity x unit price), see the
   data profiling report.
   item_row_id is a surrogate key: one source row has a blank
   LINEITEM_ID, so LINEITEM_ID cannot be the primary key.
   --------------------------------------------------------------------- */
IF OBJECT_ID(N'dbo.order_items', N'U') IS NULL
CREATE TABLE dbo.order_items (
    item_row_id          BIGINT IDENTITY(1,1) NOT NULL,
    app_name             NVARCHAR(100)  NULL,
    restaurant_id        VARCHAR(32)    NULL,
    creation_time_utc    DATETIME2(3)   NULL,
    order_id             VARCHAR(32)    NULL,
    user_id              VARCHAR(32)    NULL,
    printed_card_number  VARCHAR(64)    NULL,
    is_loyalty           BIT            NULL,
    currency             CHAR(3)        NULL,
    lineitem_id          VARCHAR(32)    NULL,
    item_category        NVARCHAR(200)  NULL,
    item_name            NVARCHAR(200)  NULL,
    item_price           DECIMAL(12,2)  NULL,
    item_quantity        INT            NULL,
    loaded_at_utc        DATETIME2(3)   NOT NULL
        CONSTRAINT df_order_items_loaded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_order_items PRIMARY KEY CLUSTERED (item_row_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_order_items_order')
    CREATE INDEX ix_order_items_order   ON dbo.order_items (order_id, lineitem_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_order_items_created')
    CREATE INDEX ix_order_items_created ON dbo.order_items (creation_time_utc);
GO

/* ---------------------------------------------------------------------
   order_item_options - add-ons / modifiers (193,017 rows)
   No natural key (the source contains exact duplicate rows), so a
   surrogate key is used.
   --------------------------------------------------------------------- */
IF OBJECT_ID(N'dbo.order_item_options', N'U') IS NULL
CREATE TABLE dbo.order_item_options (
    option_row_id        BIGINT IDENTITY(1,1) NOT NULL,
    order_id             VARCHAR(32)    NULL,
    lineitem_id          VARCHAR(32)    NULL,
    option_group_name    NVARCHAR(200)  NULL,
    option_name          NVARCHAR(200)  NULL,
    option_price         DECIMAL(12,2)  NULL,
    option_quantity      INT            NULL,
    loaded_at_utc        DATETIME2(3)   NOT NULL
        CONSTRAINT df_order_item_options_loaded DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_order_item_options PRIMARY KEY CLUSTERED (option_row_id)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_order_item_options_line')
    CREATE INDEX ix_order_item_options_line ON dbo.order_item_options (order_id, lineitem_id);
GO

/* ---------------------------------------------------------------------
   date_dim - calendar (supplied file covers 2023 only; the Glue job
   silver_dim_date extends it to 2020-2026)
   --------------------------------------------------------------------- */
IF OBJECT_ID(N'dbo.date_dim', N'U') IS NULL
CREATE TABLE dbo.date_dim (
    date_key      DATE          NOT NULL,
    [year]        SMALLINT      NOT NULL,
    [month]       TINYINT       NOT NULL,
    [week]        TINYINT       NOT NULL,
    day_of_week   VARCHAR(10)   NOT NULL,
    is_weekend    BIT           NOT NULL,
    is_holiday    BIT           NOT NULL,
    holiday_name  NVARCHAR(100) NULL,
    CONSTRAINT pk_date_dim PRIMARY KEY CLUSTERED (date_key)
);
GO
