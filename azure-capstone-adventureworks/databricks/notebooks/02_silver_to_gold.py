# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver to Gold: Star Schema Load & Aggregations
# MAGIC **Pipeline:** AdventureWorks Capstone  
# MAGIC **Layer:** Silver (cleansed) → Gold (star schema in Azure SQL Server)

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

spark = SparkSession.builder.appName("AdventureWorks_Silver_Gold").getOrCreate()

ADLS_ACCOUNT = dbutils.secrets.get(scope="adls", key="account_name")
ADLS_KEY     = dbutils.secrets.get(scope="adls", key="access_key")
SQL_JDBC     = dbutils.secrets.get(scope="sql",  key="jdbc_url")
SQL_USER     = dbutils.secrets.get(scope="sql",  key="username")
SQL_PASS     = dbutils.secrets.get(scope="sql",  key="password")

SILVER_PATH = f"abfss://silver@{ADLS_ACCOUNT}.dfs.core.windows.net"
GOLD_PATH   = f"abfss://gold@{ADLS_ACCOUNT}.dfs.core.windows.net"
LOAD_DATE   = datetime.now().strftime("%Y-%m-%d")

spark.conf.set(f"fs.azure.account.key.{ADLS_ACCOUNT}.dfs.core.windows.net", ADLS_KEY)

jdbc_props = {
    "user": SQL_USER,
    "password": SQL_PASS,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# COMMAND ----------
# MAGIC %md ## Load Silver layers

dim_customer = spark.read.parquet(f"{SILVER_PATH}/dim_customer/").filter(F.col("is_current") == True)
dim_product  = spark.read.parquet(f"{SILVER_PATH}/dim_product/").filter(F.col("is_current") == True)
fact_sales   = spark.read.parquet(f"{SILVER_PATH}/fact_sales/")

# COMMAND ----------
# MAGIC %md ## Date Dimension — Generate programmatically

from pyspark.sql.functions import explode, sequence, to_date

date_range = spark.sql("""
    SELECT explode(sequence(to_date('2010-01-01'), to_date('2030-12-31'), interval 1 day)) AS date_key
""")

dim_date = (date_range
    .withColumn("year",          F.year("date_key"))
    .withColumn("quarter",       F.quarter("date_key"))
    .withColumn("month_num",     F.month("date_key"))
    .withColumn("month_name",    F.date_format("date_key", "MMMM"))
    .withColumn("week_of_year",  F.weekofyear("date_key"))
    .withColumn("day_of_week",   F.dayofweek("date_key"))
    .withColumn("day_name",      F.date_format("date_key", "EEEE"))
    .withColumn("is_weekend",    F.when(F.dayofweek("date_key").isin([1, 7]), True).otherwise(False))
    .withColumn("fiscal_year",   F.when(F.month("date_key") >= 7,
                                        F.year("date_key") + 1).otherwise(F.year("date_key")))
    .withColumn("fiscal_quarter",F.when(F.month("date_key").isin([7,8,9]),   1)
                                  .when(F.month("date_key").isin([10,11,12]), 2)
                                  .when(F.month("date_key").isin([1,2,3]),   3)
                                  .otherwise(4)))

# Write dim_date to Gold Parquet + SQL
(dim_date.write.mode("overwrite").parquet(f"{GOLD_PATH}/dim_date/"))
(dim_date.write.jdbc(url=SQL_JDBC, table="dbo.dim_date", mode="overwrite", properties=jdbc_props))
logger.info(f"dim_date: {dim_date.count()} rows")

# COMMAND ----------
# MAGIC %md ## Write Dimension Tables to SQL Server

def write_to_sql(df, table_name: str, mode: str = "overwrite"):
    (df.write
       .jdbc(url=SQL_JDBC, table=f"dbo.{table_name}", mode=mode, properties=jdbc_props))
    logger.info(f"{table_name}: {df.count()} rows written to SQL")

write_to_sql(dim_customer, "dim_customer")
write_to_sql(dim_product,  "dim_product")

# Also write to Gold Parquet
dim_customer.write.mode("overwrite").parquet(f"{GOLD_PATH}/dim_customer/")
dim_product.write.mode("overwrite").parquet(f"{GOLD_PATH}/dim_product/")

# COMMAND ----------
# MAGIC %md ## Build Fact Table — fact_sales

fact_gold = (fact_sales
    .join(dim_customer.select("customer_id", "first_name", "last_name"),
          on="customer_id", how="left")
    .join(dim_product.select("product_id", "product_name", "list_price"),
          on="product_id", how="left")
    # Derive surrogate date key
    .withColumn("order_date_key", F.date_format(F.col("order_date"), "yyyyMMdd").cast(IntegerType()))
    .select(
        "sales_order_id",
        "sales_order_detail_id",
        "customer_id",
        "product_id",
        "order_date_key",
        "order_date",
        "ship_date",
        "order_qty",
        "unit_price",
        "discount_pct",
        "line_total",
        "load_date"
    ))

# Data quality assertion before writing Gold
null_keys = fact_gold.filter(
    F.col("customer_id").isNull() | F.col("product_id").isNull()
).count()
if null_keys > 0:
    raise ValueError(f"Referential integrity failure: {null_keys} fact rows with null FK keys")

write_to_sql(fact_gold, "fact_sales", mode="append")
fact_gold.write.mode("append").partitionBy("load_date").parquet(f"{GOLD_PATH}/fact_sales/")

# COMMAND ----------
# MAGIC %md ## Aggregated Views — KPI Tables

# Monthly revenue summary
monthly_revenue = (fact_gold
    .join(dim_date.select("date_key", "year", "month_num", "month_name", "fiscal_year"),
          fact_gold.order_date == dim_date.date_key, how="left")
    .groupBy("year", "fiscal_year", "month_num", "month_name")
    .agg(
        F.sum("line_total").alias("total_revenue"),
        F.countDistinct("sales_order_id").alias("total_orders"),
        F.sum("order_qty").alias("total_units_sold"),
        F.avg("line_total").alias("avg_order_value")
    )
    .orderBy("year", "month_num"))

write_to_sql(monthly_revenue, "agg_monthly_revenue")
logger.info("Monthly revenue aggregation complete")

# Top products by revenue
top_products = (fact_gold
    .groupBy("product_id")
    .join(dim_product.select("product_id", "product_name"), on="product_id", how="left")
    .agg(
        F.sum("line_total").alias("total_revenue"),
        F.sum("order_qty").alias("total_units_sold"),
        F.countDistinct("sales_order_id").alias("distinct_orders")
    )
    .orderBy(F.desc("total_revenue")))

write_to_sql(top_products, "agg_top_products")

logger.info("=== Silver → Gold Complete ===")
