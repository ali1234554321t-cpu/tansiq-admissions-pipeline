# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Allocation (gold)
# MAGIC Allocates students to colleges in rounds and checks the result against a one-by-one reference. Produces allocation and college_cutoffs.

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

S = "workspace.tansiq_silver"
G = "workspace.tansiq_gold"

students = spark.table(f"{S}.students").select("student_id", "student_name", "track", "governorate", "total_score")
colleges = spark.table(f"{S}.colleges").select("college_id", "college_name", "faculty", "region", "seats")

# 1) number each student's choices 1,2,3... (cleaning may have left gaps in pref_rank)
w = W.partitionBy("student_id").orderBy("pref_rank")
prefs = (spark.table(f"{S}.preferences")
         .withColumn("pref_order", F.row_number().over(w))
         .join(students.select("student_id", "total_score"), "student_id")
         .join(colleges.select("college_id", "seats"), "college_id")
         .select("student_id", "college_id", "pref_order", "total_score", "seats"))
spark.sql(f"DROP TABLE IF EXISTS {G}._tmp_prefs")
prefs.write.saveAsTable(f"{G}._tmp_prefs")
prefs = spark.table(f"{G}._tmp_prefs")

# 2) allocation in rounds. Every college ranks students by score (ties: lower student_id first).
#    Round: each student proposes to their next choice; each college keeps its best `seats`
#    students and rejects the rest; rejected students move to their next choice. Stop when nobody is rejected.
rank_w = W.partitionBy("college_id").orderBy(F.col("total_score").desc(), F.col("student_id").asc())
holding = prefs.limit(0)                       # seats held so far
proposals = prefs.filter("pref_order = 1")     # round 1: everyone asks for their first choice
rnd = 0
while True:
    rnd += 1
    cand = holding.unionByName(proposals).withColumn("_rn", F.row_number().over(rank_w))
    accepted = cand.filter("_rn <= seats").drop("_rn")
    rejected = cand.filter("_rn > seats").drop("_rn")
    spark.sql(f"DROP TABLE IF EXISTS {G}._tmp_acc_{rnd}")
    spark.sql(f"DROP TABLE IF EXISTS {G}._tmp_rej_{rnd}")
    accepted.write.saveAsTable(f"{G}._tmp_acc_{rnd}")
    rejected.write.saveAsTable(f"{G}._tmp_rej_{rnd}")
    holding = spark.table(f"{G}._tmp_acc_{rnd}")
    rej = spark.table(f"{G}._tmp_rej_{rnd}")
    n_prop, n_rej = proposals.count(), rej.count()
    print(f"round {rnd}: proposals {n_prop:,} | rejected {n_rej:,}")
    if n_rej == 0:
        break
    proposals = (rej.select("student_id", (F.col("pref_order") + 1).alias("pref_order"))
                    .join(prefs, ["student_id", "pref_order"]))      # students with no next choice drop out (unplaced)
    spark.sql(f"DROP TABLE IF EXISTS {G}._tmp_prop_{rnd}")
    proposals.write.saveAsTable(f"{G}._tmp_prop_{rnd}")
    proposals = spark.table(f"{G}._tmp_prop_{rnd}")
    if proposals.count() == 0:
        break

placed = holding.select("student_id", "college_id", "pref_order")

# 3) check the result against a simple one-by-one reference (best score picks first)
order = [r.student_id for r in students.orderBy(F.col("total_score").desc(), F.col("student_id")).select("student_id").collect()]
choices = {}
for r in prefs.orderBy("student_id", "pref_order").select("student_id", "college_id").collect():
    choices.setdefault(r.student_id, []).append(r.college_id)
left = {r.college_id: r.seats for r in colleges.collect()}
ref = {}
for sid in order:
    for c in choices.get(sid, []):
        if left[c] > 0:
            left[c] -= 1
            ref[sid] = c
            break
got = {r.student_id: r.college_id for r in placed.collect()}
print("matches the one-by-one reference:", got == ref)

# 4) gold tables
alloc = (students.join(placed, "student_id", "left")
         .withColumnRenamed("pref_order", "choice_number")
         .withColumn("status", F.when(F.col("college_id").isNotNull(), "placed").otherwise("unplaced")))
alloc.write.mode("overwrite").saveAsTable(f"{G}.allocation")
alloc = spark.table(f"{G}.allocation")

stats = (alloc.filter("status = 'placed'").groupBy("college_id")
         .agg(F.count("*").alias("admitted"), F.min("total_score").alias("cutoff_score"),
              F.round(F.avg("total_score"), 1).alias("avg_score")))
cutoffs = (colleges.join(stats, "college_id", "left")
           .withColumn("admitted", F.coalesce("admitted", F.lit(0)))
           .withColumn("fill_rate_pct", F.round(F.col("admitted") / F.col("seats") * 100, 1))
           .withColumn("is_full", F.col("admitted") >= F.col("seats")))
cutoffs.write.mode("overwrite").saveAsTable(f"{G}.college_cutoffs")

# 5) clean up scratch tables
for t in spark.sql(f"SHOW TABLES IN {G}").collect():
    if t.tableName.startswith("_tmp_"):
        spark.sql(f"DROP TABLE IF EXISTS {G}.{t.tableName}")

n_placed = alloc.filter("status = 'placed'").count()
n_all = alloc.count()
print(f"placed: {n_placed:,} of {n_all:,} students | unplaced: {n_all - n_placed:,}")
display(spark.table(f"{G}.college_cutoffs").orderBy(F.col("cutoff_score").desc())
        .select("college_name", "seats", "admitted", "fill_rate_pct", "cutoff_score", "is_full"))
