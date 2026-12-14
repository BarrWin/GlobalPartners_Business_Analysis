/* =====================================================================
   GlobalPartners - source database
   Step 2 of 3: load the three CSV files into the source tables.

   1. Copy order_items.csv, order_item_options.csv and date_dim.csv to a
      folder the SQL Server service account can read, e.g. C:\GlobalPartners\data
   2. Set @data_dir below, then run:
         sqlcmd -S <server> -E -d GlobalPartnersDB -i 02_load_source_csvs.sql

   Requires SQL Server 2017+ (BULK INSERT ... FORMAT = 'CSV' handles
   quoted values such as "Soda, Juices & Kombucha").
   The load is re-runnable: staging and target tables are emptied first.
   ===================================================================== */

USE GlobalPartnersDB;
GO
SET NOCOUNT ON;

DECLARE @data_dir NVARCHAR(400) = N'C:\GlobalPartners\data\';   -- <== change me
DECLARE @sql NVARCHAR(MAX);

/* ---------- staging tables: every column as text, exactly as in the files */
DROP TABLE IF EXISTS dbo.stg_order_items;
CREATE TABLE dbo.stg_order_items (
    APP_NAME NVARCHAR(200), RESTAURANT_ID NVARCHAR(64), CREATION_TIME_UTC NVARCHAR(64),
    ORDER_ID NVARCHAR(64), USER_ID NVARCHAR(64), PRINTED_CARD_NUMBER NVARCHAR(64),
    IS_LOYALTY NVARCHAR(10), CURRENCY NVARCHAR(10), LINEITEM_ID NVARCHAR(64),
    ITEM_CATEGORY NVARCHAR(400), ITEM_NAME NVARCHAR(400), ITEM_PRICE NVARCHAR(32),
    ITEM_QUANTITY NVARCHAR(32));

DROP TABLE IF EXISTS dbo.stg_order_item_options;
CREATE TABLE dbo.stg_order_item_options (
    ORDER_ID NVARCHAR(64), LINEITEM_ID NVARCHAR(64), OPTION_GROUP_NAME NVARCHAR(400),
    OPTION_NAME NVARCHAR(400), OPTION_PRICE NVARCHAR(32), OPTION_QUANTITY NVARCHAR(32));

DROP TABLE IF EXISTS dbo.stg_date_dim;
CREATE TABLE dbo.stg_date_dim (
    date_key NVARCHAR(20), [year] NVARCHAR(10), [month] NVARCHAR(10), [week] NVARCHAR(10),
    day_of_week NVARCHAR(20), is_weekend NVARCHAR(10), is_holiday NVARCHAR(10),
    holiday_name NVARCHAR(200));

/* ---------- bulk load (header row skipped) */
SET @sql = N'BULK INSERT dbo.stg_order_items FROM ''' + @data_dir + N'order_items.csv''
  WITH (FORMAT = ''CSV'', FIRSTROW = 2, FIELDQUOTE = ''"'', ROWTERMINATOR = ''0x0a'', TABLOCK);';
EXEC sp_executesql @sql;

SET @sql = N'BULK INSERT dbo.stg_order_item_options FROM ''' + @data_dir + N'order_item_options.csv''
  WITH (FORMAT = ''CSV'', FIRSTROW = 2, FIELDQUOTE = ''"'', ROWTERMINATOR = ''0x0a'', TABLOCK);';
EXEC sp_executesql @sql;

SET @sql = N'BULK INSERT dbo.stg_date_dim FROM ''' + @data_dir + N'date_dim.csv''
  WITH (FORMAT = ''CSV'', FIRSTROW = 2, FIELDQUOTE = ''"'', ROWTERMINATOR = ''0x0a'', TABLOCK);';
EXEC sp_executesql @sql;

/* ---------- typed load into the source tables */
BEGIN TRANSACTION;

TRUNCATE TABLE dbo.order_items;
INSERT INTO dbo.order_items (app_name, restaurant_id, creation_time_utc, order_id, user_id,
       printed_card_number, is_loyalty, currency, lineitem_id, item_category, item_name,
       item_price, item_quantity)
SELECT NULLIF(APP_NAME, ''), NULLIF(RESTAURANT_ID, ''),
       TRY_CONVERT(DATETIME2(3), CREATION_TIME_UTC, 127),      -- ISO-8601 with Z
       NULLIF(ORDER_ID, ''), NULLIF(USER_ID, ''), NULLIF(PRINTED_CARD_NUMBER, ''),
       TRY_CONVERT(BIT, IS_LOYALTY),                            -- 'TRUE'/'FALSE'
       NULLIF(CURRENCY, ''), NULLIF(LINEITEM_ID, ''),
       NULLIF(ITEM_CATEGORY, ''), NULLIF(ITEM_NAME, ''),
       TRY_CONVERT(DECIMAL(12,2), ITEM_PRICE), TRY_CONVERT(INT, ITEM_QUANTITY)
FROM dbo.stg_order_items;

TRUNCATE TABLE dbo.order_item_options;
INSERT INTO dbo.order_item_options (order_id, lineitem_id, option_group_name, option_name,
       option_price, option_quantity)
SELECT NULLIF(ORDER_ID, ''), NULLIF(LINEITEM_ID, ''), NULLIF(OPTION_GROUP_NAME, ''),
       NULLIF(OPTION_NAME, ''), TRY_CONVERT(DECIMAL(12,2), OPTION_PRICE),
       TRY_CONVERT(INT, OPTION_QUANTITY)
FROM dbo.stg_order_item_options;

DELETE FROM dbo.date_dim;
INSERT INTO dbo.date_dim (date_key, [year], [month], [week], day_of_week, is_weekend,
       is_holiday, holiday_name)
SELECT TRY_CONVERT(DATE, date_key, 105),                        -- DD-MM-YYYY
       [year], [month], [week], day_of_week,
       TRY_CONVERT(BIT, is_weekend), TRY_CONVERT(BIT, is_holiday),
       NULLIF(REPLACE(holiday_name, CHAR(13), ''), '')          -- file uses CRLF
FROM dbo.stg_date_dim;

COMMIT TRANSACTION;

/* ---------- integrity check: expect 203519 / 193017 / 365 */
SELECT 'order_items' AS table_name, COUNT(*) AS row_count,
       SUM(CASE WHEN creation_time_utc IS NULL THEN 1 ELSE 0 END) AS bad_timestamps
FROM dbo.order_items
UNION ALL SELECT 'order_item_options', COUNT(*), NULL FROM dbo.order_item_options
UNION ALL SELECT 'date_dim', COUNT(*), NULL FROM dbo.date_dim;

DROP TABLE dbo.stg_order_items;
DROP TABLE dbo.stg_order_item_options;
DROP TABLE dbo.stg_date_dim;
GO
