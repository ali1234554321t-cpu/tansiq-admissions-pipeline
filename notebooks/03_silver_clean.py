# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver cleaning
# MAGIC Latest submission wins, types are fixed, invalid rows go to quarantine tables with a reason.

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

B = "workspace.tansiq_bronze"
S = "workspace.tansiq_silver"
day = F.regexp_extract("_source_file", r"day_(\d+)", 1).cast("int")

# ---------- 1) colleges: just fix types ----------
colleges = (spark.table(f"{B}.colleges_raw").select(
    F.trim("college_id").alias("college_id"),
    F.trim("college_name").alias("college_name"),
    F.trim("faculty").alias("faculty"),
    F.trim("region").alias("region"),
    F.split(F.trim("allowed_tracks"), ",").alias("allowed_tracks"),
    F.col("seats").cast("int").alias("seats")))
colleges.write.mode("overwrite").saveAsTable(f"{S}.colleges")

# ---------- 2) students: latest submission wins, then validate ----------
st = (spark.table(f"{B}.students_raw").select(
    F.col("student_id").cast("long").alias("student_id"),
    F.trim("student_name").alias("student_name"),
    F.lower(F.trim("track")).alias("track"),
    F.col("governorate"),
    F.col("total_score").cast("double").alias("total_score"),
    day.alias("submitted_day"), "_source_file", "_ingested_at"))

w = W.partitionBy("student_id").orderBy(F.col("submitted_day").desc(), F.col("_ingested_at").desc())
st = st.withColumn("_rn", F.row_number().over(w))
dups_removed = st.filter("_rn > 1").count()
latest = st.filter("_rn = 1").drop("_rn")

reason = (F.when(F.col("student_id").isNull(), "student_id_missing")
           .when(F.col("total_score").isNull() | ~F.col("total_score").between(0, 410), "score_out_of_range")
           .when(F.col("track").isNull() | ~F.col("track").isin("science", "math", "literary"), "track_invalid"))
latest = latest.withColumn("_reason", reason)

good = (latest.filter("_reason IS NULL").drop("_reason")
        .withColumn("governorate", F.coalesce("governorate", F.lit("Unknown"))))
bad = latest.filter("_reason IS NOT NULL")
good.write.mode("overwrite").saveAsTable(f"{S}.students")
bad.write.mode("overwrite").saveAsTable(f"{S}.students_quarantine")

# ---------- 3) preferences: keep only each student's latest list, then validate ----------
pf = (spark.table(f"{B}.preferences_raw").select(
    F.col("student_id").cast("long").alias("student_id"),
    F.col("pref_rank").cast("int").alias("pref_rank"),
    F.trim("college_id").alias("college_id"),
    day.alias("submitted_day"), "_source_file"))
mx = pf.groupBy("student_id").agg(F.max("submitted_day").alias("_max_day"))
pf = pf.join(mx, "student_id").filter("submitted_day = _max_day").drop("_max_day")

pj = (pf.join(good.select("student_id", "track"), "student_id", "left")
        .join(colleges.select("college_id", "allowed_tracks"), "college_id", "left"))
preason = (F.when(F.col("track").isNull(), "student_not_valid")
            .when(F.col("allowed_tracks").isNull(), "unknown_college")
            .when(~F.array_contains("allowed_tracks", F.col("track")), "track_not_allowed"))
pj = pj.withColumn("_reason", preason)

(pj.filter("_reason IS NULL").select("student_id", "pref_rank", "college_id")
   .write.mode("overwrite").saveAsTable(f"{S}.preferences"))
(pj.filter("_reason IS NOT NULL").select("student_id", "pref_rank", "college_id", "_reason", "_source_file")
   .write.mode("overwrite").saveAsTable(f"{S}.preferences_quarantine"))

# ---------- 4) quality report ----------
n_good  = spark.table(f"{S}.students").count()
n_bad   = spark.table(f"{S}.students_quarantine").count()
n_unk   = spark.table(f"{S}.students").filter(F.col("governorate") == "Unknown").count()
n_pgood = spark.table(f"{S}.preferences").count()
n_pbad  = spark.table(f"{S}.preferences_quarantine").count()
print(f"duplicate student submissions removed: {dups_removed:,}")
print(f"students kept: {n_good:,} | quarantined: {n_bad:,}")
print(f"unknown governorate (kept, labelled Unknown): {n_unk:,}")
print(f"preferences kept: {n_pgood:,} | quarantined: {n_pbad:,}")
display(spark.table(f"{S}.preferences_quarantine").groupBy("_reason").count())
