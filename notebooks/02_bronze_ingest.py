# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze ingestion
# MAGIC Auto Loader reads only new files from the landing Volume into raw tables. Columns stay as text so bad values never break ingestion.

# COMMAND ----------

from pyspark.sql import functions as F

LANDING = "/Volumes/workspace/tansiq_bronze/landing"
STATE   = "/Volumes/workspace/tansiq_bronze/state"
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.tansiq_bronze.state")   # where Auto Loader remembers which files it has read

def ingest(source):
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", "true")
          .option("cloudFiles.schemaLocation", f"{STATE}/{source}/schema")
          .load(f"{LANDING}/{source}")
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_ingested_at", F.current_timestamp()))
    (df.writeStream
       .option("checkpointLocation", f"{STATE}/{source}/checkpoint")
       .trigger(availableNow=True)
       .toTable(f"workspace.tansiq_bronze.{source}_raw")
       .awaitTermination())

for src in ["colleges", "students", "preferences"]:
    ingest(src)

for src in ["colleges", "students", "preferences"]:
    n = spark.table(f"workspace.tansiq_bronze.{src}_raw").count()
    print(f"{src}_raw: {n:,} rows")
