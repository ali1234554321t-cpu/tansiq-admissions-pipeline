# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Creates the bronze, silver and gold schemas and the landing Volume. Run once.

# COMMAND ----------

CATALOG = "workspace"

for stmt in [
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.tansiq_bronze",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.tansiq_silver",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.tansiq_gold",
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.tansiq_bronze.landing",
]:
    spark.sql(stmt)

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
print("Landing path: /Volumes/workspace/tansiq_bronze/landing")
