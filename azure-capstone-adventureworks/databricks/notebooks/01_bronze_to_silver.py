# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze to Silver: Cleansing, SCD Type 2, Incremental Load
# MAGIC **Pipeline:** AdventureWorks Capstone  
# MAGIC **Layer:** Bronze (raw) → Silver (cleansed, historised)

# COMMAND ----------
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.appName("AdventureWorks_Bronze_Silver").getOrCreate()

# COMMAND ----------
# MAGIC %md ## Configuration

ADLS_ACCOUNT   = dbutils.secrets.get(scope="adls", key="account_name")
ADLS_KEY       = dbutils.secrets.get(scope="adls", key="access_key")
SQL_JDBC       = dbutils.secrets.get(scope="sql",  key="jdbc_url")
SQL_USER       = dbutils.secrets.get(scope="sql",  key="username")
SQL_PASS       = dbutils.secrets.get(scope="sql",  key="password")

BRONZE_PATH = f"abfss://bronze@{ADLS_ACCOUNT}.dfs.core.windows.net"
SILVER_PATH = f"abfss://silver@{ADLS_ACCOUNT}.dfs.core.windows.net"
LOAD_DATE   = datetime.now().strftime("%Y-%m-%d")

spark.conf.set(f"fs.azure.account.key.{ADLS_ACCOUNT}.dfs.core.windows.net", ADLS_KEY)

# COMMAND ----------
# MAGIC %md ## Helper: Watermark (Incremental Load)

def get_last_watermark(table_name: str) -> str:
    """Retrieve last successfully loaded timestamp from SQL watermark table."""
    query = f"SELECT last_loaded FROM watermark_control WHERE table_name = '{table_name}'"
    df = (spark.read.format("jdbc")
          .option("url", SQL_JDBC)
          .option("query", query)
          .option("user", SQL_USER)
          .option("password", SQL_PASS)
          .load())
    if df.count() == 0:
        return "1900-01-01 00:00:00"
    return df.first()["last_loaded"]

def update_watermark(table_name: str, new_timestamp: str):
    """Update watermark after successful load."""
    jdbc_props = {"user": SQL_USER, "password": SQL_PASS, "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
    data = [(table_name, new_timestamp)]
    schema = StructType([
        StructField("table_name", StringType()),
        StructField("last_loaded", StringType())
    ])
    df = spark.createDataFrame(data, schema)
    df.write.jdbc(url=SQL_JDBC, table="watermark_control", mode="overwrite", properties=jdbc_props)
    logger.info(f"Watermark updated: {table_name} → {new_timestamp}")

# COMMAND ----------
# MAGIC %md ## Customer Dimension — SCD Type 2

def process_customers():
    watermark = get_last_watermark("dim_customer")
    logger.info(f"Loading customers updated after: {watermark}")

    # Read incremental Bronze data
    bronze_df = (spark.read
                 .option("header", True)
                 .option("inferSchema", True)
                 .csv(f"{BRONZE_PATH}/customers/")
                 .filter(F.col("modified_date") > watermark))

    if bronze_df.count() == 0:
        logger.info("No new customer records. Skipping.")
        return

    # --- Cleanse ---
    clean_df = (bronze_df
        .withColumn("first_name",    F.trim(F.col("first_name")))
        .withColumn("last_name",     F.trim(F.col("last_name")))
        .withColumn("email_address", F.lower(F.trim(F.col("email_address"))))
        .withColumn("phone",         F.regexp_replace(F.col("phone"), r"[^0-9+]", ""))
        .dropDuplicates(["customer_id"])
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("email_address").rlike(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$")))

    # --- SCD Type 2 ---
    try:
        existing_df = spark.read.parquet(f"{SILVER_PATH}/dim_customer/")
    except Exception:
        existing_df = None

    if existing_df is None:
        # First load — no history yet
        silver_df = (clean_df
            .withColumn("effective_date", F.lit(LOAD_DATE).cast(DateType()))
            .withColumn("expiry_date",    F.lit("9999-12-31").cast(DateType()))
            .withColumn("is_current",     F.lit(True))
            .withColumn("load_date",      F.lit(LOAD_DATE)))
    else:
        # Identify changed records
        changed = (clean_df.alias("new")
            .join(existing_df.filter(F.col("is_current") == True).alias("cur"),
                  on="customer_id", how="inner")
            .filter(
                (F.col("new.first_name")    != F.col("cur.first_name")) |
                (F.col("new.last_name")     != F.col("cur.last_name")) |
                (F.col("new.email_address") != F.col("cur.email_address"))
            )
            .select("new.*"))

        # Expire old records
        expired = (existing_df
            .join(changed.select("customer_id"), on="customer_id", how="inner")
            .filter(F.col("is_current") == True)
            .withColumn("expiry_date", F.lit(LOAD_DATE).cast(DateType()))
            .withColumn("is_current",  F.lit(False)))

        unchanged = existing_df.join(changed.select("customer_id"), on="customer_id", how="left_anti")

        new_versions = (changed
            .withColumn("effective_date", F.lit(LOAD_DATE).cast(DateType()))
            .withColumn("expiry_date",    F.lit("9999-12-31").cast(DateType()))
            .withColumn("is_current",     F.lit(True))
            .withColumn("load_date",      F.lit(LOAD_DATE)))

        silver_df = unchanged.union(expired).union(new_versions)

    # --- Schema drift guard ---
    expected_cols = {"customer_id", "first_name", "last_name", "email_address", "phone"}
    actual_cols = set(clean_df.columns)
    unexpected = actual_cols - expected_cols
    if unexpected:
        raise ValueError(f"Schema drift detected — unexpected columns: {unexpected}")

    # Write Silver
    (silver_df.write
        .mode("overwrite")
        .partitionBy("load_date")
        .parquet(f"{SILVER_PATH}/dim_customer/"))

    update_watermark("dim_customer", LOAD_DATE)
    logger.info(f"dim_customer written: {silver_df.count()} records")


# COMMAND ----------
# MAGIC %md ## Product Dimension — SCD Type 2

def process_products():
    watermark = get_last_watermark("dim_product")
    bronze_df = (spark.read
                 .option("header", True)
                 .option("inferSchema", True)
                 .csv(f"{BRONZE_PATH}/products/")
                 .filter(F.col("modified_date") > watermark))

    if bronze_df.count() == 0:
        logger.info("No new product records. Skipping.")
        return

    clean_df = (bronze_df
        .withColumn("product_name",  F.trim(F.col("product_name")))
        .withColumn("list_price",    F.col("list_price").cast(DecimalType(10, 2)))
        .withColumn("standard_cost", F.col("standard_cost").cast(DecimalType(10, 2)))
        .withColumn("weight",        F.col("weight").cast(FloatType()))
        .fillna({"weight": 0.0, "standard_cost": 0.0})
        .dropDuplicates(["product_id"])
        .filter(F.col("product_id").isNotNull())
        .filter(F.col("list_price") >= 0))

    # SCD Type 2 (same pattern as customers)
    clean_df = (clean_df
        .withColumn("effective_date", F.lit(LOAD_DATE).cast(DateType()))
        .withColumn("expiry_date",    F.lit("9999-12-31").cast(DateType()))
        .withColumn("is_current",     F.lit(True))
        .withColumn("load_date",      F.lit(LOAD_DATE)))

    (clean_df.write
        .mode("overwrite")
        .partitionBy("load_date")
        .parquet(f"{SILVER_PATH}/dim_product/"))

    update_watermark("dim_product", LOAD_DATE)
    logger.info(f"dim_product written: {clean_df.count()} records")


# COMMAND ----------
# MAGIC %md ## Sales Orders — Incremental Fact Load

def process_sales_orders():
    watermark = get_last_watermark("fact_sales")
    bronze_df = (spark.read
                 .option("header", True)
                 .option("inferSchema", True)
                 .csv(f"{BRONZE_PATH}/sales_orders/")
                 .filter(F.col("order_date") > watermark))

    if bronze_df.count() == 0:
        logger.info("No new sales orders. Skipping.")
        return

    clean_df = (bronze_df
        .withColumn("order_date",    F.to_date(F.col("order_date"), "yyyy-MM-dd"))
        .withColumn("ship_date",     F.to_date(F.col("ship_date"),  "yyyy-MM-dd"))
        .withColumn("unit_price",    F.col("unit_price").cast(DecimalType(10, 2)))
        .withColumn("order_qty",     F.col("order_qty").cast(IntegerType()))
        .withColumn("line_total",    F.col("unit_price") * F.col("order_qty"))
        .withColumn("discount_pct",  F.col("discount_pct").cast(FloatType()))
        .fillna({"discount_pct": 0.0})
        .filter(F.col("sales_order_id").isNotNull())
        .filter(F.col("order_qty") > 0)
        .filter(F.col("unit_price") >= 0)
        .withColumn("load_date", F.lit(LOAD_DATE)))

    (clean_df.write
        .mode("append")
        .partitionBy("load_date")
        .parquet(f"{SILVER_PATH}/fact_sales/"))

    update_watermark("fact_sales", LOAD_DATE)
    logger.info(f"fact_sales written: {clean_df.count()} records")


# COMMAND ----------
# MAGIC %md ## Run All

if __name__ == "__main__":
    logger.info("=== Starting Bronze → Silver ===")
    process_customers()
    process_products()
    process_sales_orders()
    logger.info("=== Bronze → Silver Complete ===")
