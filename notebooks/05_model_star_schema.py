# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Star schema (gold)
# MAGIC Builds dim_student, dim_college, dim_governorate and fact_admission, then runs 6 data quality checks that fail loudly.

# COMMAND ----------

from pyspark.sql import functions as F

S = "workspace.tansiq_silver"
G = "workspace.tansiq_gold"

# ---------- dim_college ----------
dim_college = (spark.table(f"{S}.colleges").select(
    "college_id", "college_name", "faculty", "region",
    F.concat_ws(",", "allowed_tracks").alias("allowed_tracks"), "seats"))
dim_college.write.mode("overwrite").saveAsTable(f"{G}.dim_college")

# ---------- dim_governorate (group governorates into broad areas of Egypt) ----------
area = {"Cairo": "Greater Cairo", "Giza": "Greater Cairo", "Alexandria": "Alexandria",
        "Dakahlia": "Delta", "Sharqia": "Delta", "Gharbia": "Delta", "Menoufia": "Delta", "Beheira": "Delta",
        "Assiut": "Upper Egypt", "Sohag": "Upper Egypt", "Qena": "Upper Egypt", "Minya": "Upper Egypt",
        "Unknown": "Unknown"}
dim_gov = spark.createDataFrame([(g, a) for g, a in area.items()], ["governorate", "egypt_area"])
dim_gov.write.mode("overwrite").saveAsTable(f"{G}.dim_governorate")

# ---------- dim_student ----------
band = (F.when(F.col("total_score") >= 380, "380+")
         .when(F.col("total_score") >= 360, "360-379")
         .when(F.col("total_score") >= 340, "340-359")
         .when(F.col("total_score") >= 320, "320-339")
         .when(F.col("total_score") >= 300, "300-319")
         .otherwise("below 300"))
band_order = (F.when(F.col("total_score") >= 380, 1).when(F.col("total_score") >= 360, 2)
               .when(F.col("total_score") >= 340, 3).when(F.col("total_score") >= 320, 4)
               .when(F.col("total_score") >= 300, 5).otherwise(6))
dim_student = (spark.table(f"{S}.students")
               .select("student_id", "student_name", "track", "governorate", "total_score")
               .withColumn("score_band", band).withColumn("score_band_order", band_order))
dim_student.write.mode("overwrite").saveAsTable(f"{G}.dim_student")

# ---------- fact_admission: one row per student (the result of the allocation) ----------
n_choices = spark.table(f"{S}.preferences").groupBy("student_id").agg(F.count("*").alias("num_choices"))
submitted = spark.table(f"{S}.students").select("student_id", "submitted_day")
fact = (spark.table(f"{G}.allocation")
        .select("student_id", "college_id", "choice_number", "status")
        .join(n_choices, "student_id", "left")
        .join(submitted, "student_id", "left")
        .withColumn("num_choices", F.coalesce("num_choices", F.lit(0)))
        .withColumn("is_placed", (F.col("status") == "placed").cast("int")))
fact.write.mode("overwrite").saveAsTable(f"{G}.fact_admission")

# ---------- data quality checks: fail loudly if the model is broken ----------
f = spark.table(f"{G}.fact_admission"); ds = spark.table(f"{G}.dim_student")
dc = spark.table(f"{G}.dim_college");   dg = spark.table(f"{G}.dim_governorate")

checks = {
    "one fact row per student": f.count() == ds.count() == f.select("student_id").distinct().count(),
    "no duplicate students in dim_student": ds.count() == ds.select("student_id").distinct().count(),
    "every admitted college exists in dim_college":
        f.filter("college_id IS NOT NULL").join(dc, "college_id", "left_anti").count() == 0,
    "every governorate exists in dim_governorate": ds.join(dg, "governorate", "left_anti").count() == 0,
    "placed students = sum of admitted per college":
        f.filter("is_placed = 1").count() == spark.table(f"{G}.college_cutoffs").agg(F.sum("admitted")).collect()[0][0],
    "no college is over its seats":
        spark.table(f"{G}.college_cutoffs").filter("admitted > seats").count() == 0,
}
for name, ok in checks.items():
    print(("PASS  " if ok else "FAIL  ") + name)
assert all(checks.values()), "data quality check failed, do not publish the dashboard"

print(f"dim_college {dc.count()} | dim_governorate {dg.count()} | dim_student {ds.count():,} | fact_admission {f.count():,}")

# ---------- try the star schema: admitted students by area of Egypt and faculty ----------
display(spark.sql(f"""
SELECT g.egypt_area, c.faculty, COUNT(*) AS admitted
FROM {G}.fact_admission f
JOIN {G}.dim_student s    ON f.student_id = s.student_id
JOIN {G}.dim_governorate g ON s.governorate = g.governorate
JOIN {G}.dim_college c    ON f.college_id = c.college_id
WHERE f.is_placed = 1
GROUP BY g.egypt_area, c.faculty
ORDER BY g.egypt_area, admitted DESC
"""))
