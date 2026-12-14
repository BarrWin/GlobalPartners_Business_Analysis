"""
Glue job: seed_rds_source  (one-time, demo deployments only)

In production, on-prem SQL Server replicates into Amazon RDS (sql/sqlserver/03).
For a demo account with no on-prem network, this job plays that role: it creates
GlobalPartnersDB and the three source tables on RDS (same DDL as
sql/sqlserver/01) and loads the CSV files from S3. Re-running reloads the tables.

Arguments: --connection_name  --seed_path (s3://.../seed/)
"""
import re

from pyspark.sql import functions as F

from common.gp_io import get_args, init

args = get_args(["connection_name", "seed_path", "warehouse_path"])
glue, spark, job = init(args)

conf = glue.extract_jdbc_conf(args["connection_name"])
host = re.search(r"jdbc:sqlserver://([^;/]+)", conf["url"]).group(1)
base_url = f"jdbc:sqlserver://{host};encrypt=true;trustServerCertificate=true"
db_url = base_url + ";databaseName=GlobalPartnersDB"
props = {"user": conf["user"], "password": conf["password"],
         "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}

DDL = [
    """IF OBJECT_ID(N'dbo.order_items', N'U') IS NULL
    CREATE TABLE dbo.order_items (
      item_row_id BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_order_items PRIMARY KEY,
      app_name NVARCHAR(100), restaurant_id VARCHAR(32), creation_time_utc DATETIME2(3),
      order_id VARCHAR(32), user_id VARCHAR(32), printed_card_number VARCHAR(64), is_loyalty BIT,
      currency CHAR(3), lineitem_id VARCHAR(32), item_category NVARCHAR(200), item_name NVARCHAR(200),
      item_price DECIMAL(12,2), item_quantity INT,
      loaded_at_utc DATETIME2(3) NOT NULL CONSTRAINT df_oi_loaded DEFAULT SYSUTCDATETIME())""",
    """IF OBJECT_ID(N'dbo.order_item_options', N'U') IS NULL
    CREATE TABLE dbo.order_item_options (
      option_row_id BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_order_item_options PRIMARY KEY,
      order_id VARCHAR(32), lineitem_id VARCHAR(32), option_group_name NVARCHAR(200),
      option_name NVARCHAR(200), option_price DECIMAL(12,2), option_quantity INT,
      loaded_at_utc DATETIME2(3) NOT NULL CONSTRAINT df_oo_loaded DEFAULT SYSUTCDATETIME())""",
    """IF OBJECT_ID(N'dbo.date_dim', N'U') IS NULL
    CREATE TABLE dbo.date_dim (
      date_key DATE NOT NULL CONSTRAINT pk_date_dim PRIMARY KEY, [year] SMALLINT, [month] TINYINT,
      [week] TINYINT, day_of_week VARCHAR(10), is_weekend BIT, is_holiday BIT, holiday_name NVARCHAR(100))""",
    "TRUNCATE TABLE dbo.order_items",
    "TRUNCATE TABLE dbo.order_item_options",
    "TRUNCATE TABLE dbo.date_dim",
]


def execute(url, statements):
    jvm = spark.sparkContext._gateway.jvm
    conn = jvm.java.sql.DriverManager.getConnection(url, props["user"], props["password"])
    try:
        stmt = conn.createStatement()
        for s in statements:
            stmt.execute(s)
    finally:
        conn.close()


execute(base_url, ["IF DB_ID(N'GlobalPartnersDB') IS NULL CREATE DATABASE GlobalPartnersDB"])
execute(db_url, DDL)

seed = args["seed_path"].rstrip("/")


def read(name):
    return (spark.read.option("header", True).option("quote", '"').option("escape", '"')
            .csv(f"{seed}/{name}.csv.gz"))


def blank(c):
    return F.when(F.trim(F.col(c)) != "", F.col(c))


items = read("order_items").select(
    blank("APP_NAME").alias("app_name"), blank("RESTAURANT_ID").alias("restaurant_id"),
    F.col("CREATION_TIME_UTC").cast("timestamp").alias("creation_time_utc"),
    blank("ORDER_ID").alias("order_id"), blank("USER_ID").alias("user_id"),
    blank("PRINTED_CARD_NUMBER").alias("printed_card_number"),
    (F.upper("IS_LOYALTY") == "TRUE").alias("is_loyalty"), blank("CURRENCY").alias("currency"),
    blank("LINEITEM_ID").alias("lineitem_id"), blank("ITEM_CATEGORY").alias("item_category"),
    blank("ITEM_NAME").alias("item_name"), F.col("ITEM_PRICE").cast("decimal(12,2)").alias("item_price"),
    F.col("ITEM_QUANTITY").cast("int").alias("item_quantity"))
options = read("order_item_options").select(
    blank("ORDER_ID").alias("order_id"), blank("LINEITEM_ID").alias("lineitem_id"),
    blank("OPTION_GROUP_NAME").alias("option_group_name"), blank("OPTION_NAME").alias("option_name"),
    F.col("OPTION_PRICE").cast("decimal(12,2)").alias("option_price"),
    F.col("OPTION_QUANTITY").cast("int").alias("option_quantity"))
dates = read("date_dim").select(
    F.to_date("date_key", "dd-MM-yyyy").alias("date_key"), F.col("year").cast("short").alias("year"),
    F.col("month").cast("byte").alias("month"), F.col("week").cast("byte").alias("week"), "day_of_week",
    (F.upper("is_weekend") == "TRUE").alias("is_weekend"), (F.upper("is_holiday") == "TRUE").alias("is_holiday"),
    blank("holiday_name").alias("holiday_name"))

for df, table in [(items, "dbo.order_items"), (options, "dbo.order_item_options"), (dates, "dbo.date_dim")]:
    df.write.mode("append").option("batchsize", 5000).jdbc(db_url, table, properties=props)
    print(f"[seed_rds_source] {table}: {df.count()} rows loaded")

job.commit()
