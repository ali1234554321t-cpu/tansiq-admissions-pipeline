# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Generate simulated data
# MAGIC Creates simulated students, colleges and ranked preferences as 5 daily CSV drops, with deliberate dirty data (impossible scores, missing governorate, re-submissions, unknown college codes). Run once. All data is simulated.

# COMMAND ----------

import random, math, os
import numpy as np
import pandas as pd

BASE = "/Volumes/workspace/tansiq_bronze/landing"
N_STUDENTS = 20000
N_DAYS = 5
rng = np.random.default_rng(42); random.seed(42)

# ---- colleges: (faculty, region, allowed tracks, seats, target_score, popularity) ----
ALL = "science,math,literary"
spec = []
for r, s, t in [("Cairo",500,392),("Alexandria",450,388),("Mansoura",400,384),("Tanta",400,380),("Assiut",350,372)]:
    spec.append(("Medicine", r, "science", s, t, 10))
for r, s, t in [("Cairo",250,385),("Alexandria",250,380)]:
    spec.append(("Dentistry", r, "science", s, t, 8))
for r, s, t in [("Cairo",400,378),("Alexandria",400,372),("Tanta",350,365)]:
    spec.append(("Pharmacy", r, "science", s, t, 8))
for r, s, t in [("Cairo",900,375),("Alexandria",800,368),("Mansoura",700,360),("Assiut",600,350)]:
    spec.append(("Engineering", r, "math", s, t, 9))
for r, s, t in [("Cairo",300,380),("Mansoura",250,365)]:
    spec.append(("Computer Science & AI", r, "math", s, t, 9))
for r, s, t in [("Cairo",800,330),("Alexandria",700,322),("Tanta",600,315)]:
    spec.append(("Science", r, "science,math", s, t, 5))
for r, s, t in [("Cairo",1500,335),("Alexandria",1300,325),("Mansoura",1200,315)]:
    spec.append(("Commerce", r, ALL, s, t, 7))
for r, s, t in [("Cairo",1200,340),("Alexandria",1000,330)]:
    spec.append(("Law", r, ALL, s, t, 7))
for r, s, t in [("Cairo",1500,310),("Alexandria",1300,300),("Assiut",1100,285)]:
    spec.append(("Arts", r, "literary", s, t, 4))
spec.append(("Mass Communication", "Cairo", "literary", 500, 345, 6))
for r, s, t in [("Cairo",1500,290),("Tanta",1300,280)]:
    spec.append(("Education", r, ALL, s, t, 3))
colleges = pd.DataFrame(spec, columns=["faculty","region","allowed_tracks","seats","_target","_pop"])
colleges.insert(0, "college_id", [f"C{i+1:03d}" for i in range(len(colleges))])
colleges["college_name"] = colleges.faculty + " - " + colleges.region

# ---- students ----
first = ["Ahmed","Mohamed","Mahmoud","Omar","Youssef","Ali","Hassan","Khaled","Mostafa","Ibrahim",
         "Fatma","Mariam","Nour","Salma","Aya","Sara","Hana","Yasmin","Rana","Dina"]
last = ["Hassan","Ibrahim","Mahmoud","Salem","Farouk","Nasser","Abdelrahman","Saad","Zaki","Fahmy",
        "Mansour","Gaber","Taha","Kamel","Shawky","Hamed","Essam","Ragab","Lotfy","Badawy"]
govs = ["Cairo","Giza","Alexandria","Dakahlia","Sharqia","Gharbia","Menoufia","Beheira","Assiut","Sohag","Qena","Minya"]
gov_w = np.array([12,10,9,8,7,6,5,5,5,5,4,4], float); gov_w /= gov_w.sum()

ids = rng.choice(np.arange(100000, 999999), N_STUDENTS, replace=False)
track = rng.choice(["science","math","literary"], N_STUDENTS, p=[0.38,0.22,0.40])
mu = np.where(track=="literary", 300, 330)
score = np.clip(rng.normal(mu, 48, N_STUDENTS), 180, 410).round(1)
students = pd.DataFrame({
    "student_id": ids,
    "student_name": [f"{random.choice(first)} {random.choice(last)}" for _ in range(N_STUDENTS)],
    "track": track,
    "governorate": rng.choice(govs, N_STUDENTS, p=gov_w),
    "total_score": score,
})

# ---- preferences: eligible colleges, weighted by popularity and closeness to the student's score ----
prefs = []
for sid, tr, sc in zip(students.student_id, students.track, students.total_score):
    el = colleges[colleges.allowed_tracks.str.contains(tr)]
    w = el._pop.values * np.exp(-np.abs(sc - el._target.values) / 40.0)
    w = w / w.sum()
    k = int(rng.integers(4, 11))
    k = min(k, len(el))
    pick = rng.choice(len(el), k, replace=False, p=w)
    ordered = el.iloc[pick].sort_values("_target", ascending=False)   # ambitious first
    for rank, cid in enumerate(ordered.college_id, 1):
        prefs.append((sid, rank, cid))
prefs = pd.DataFrame(prefs, columns=["student_id","pref_rank","college_id"])

# ---- split into daily submission files, then inject realistic dirt ----
day = rng.integers(1, N_DAYS + 1, N_STUDENTS)
students["submitted_day"] = day
os.makedirs(f"{BASE}/colleges", exist_ok=True)
colleges[["college_id","college_name","faculty","region","allowed_tracks","seats"]].to_csv(f"{BASE}/colleges/colleges.csv", index=False)

for d in range(1, N_DAYS + 1):
    s = students[students.submitted_day == d].drop(columns="submitted_day").copy()
    p = prefs[prefs.student_id.isin(s.student_id)].copy()
    n = len(s)
    # 1) invalid scores (impossible values)
    bad = s.sample(max(1, int(n*0.01)), random_state=d).index
    s.loc[bad, "total_score"] = rng.choice([-5, 450, 999], len(bad))
    # 2) missing governorate
    miss = s.sample(max(1, int(n*0.01)), random_state=d+10).index
    s.loc[miss, "governorate"] = None
    # 3) re-submissions: same student sent again (from day 2 on), preferences changed
    if d > 1:
        prev = students[students.submitted_day < d].sample(int(n*0.02), random_state=d+20)
        s = pd.concat([s, prev.drop(columns="submitted_day")])
        newp = prefs[prefs.student_id.isin(prev.student_id)].copy()
        newp["college_id"] = newp.groupby("student_id").college_id.transform(lambda x: x.sample(frac=1, random_state=d).values)
        p = pd.concat([p, newp])
    # 4) preferences pointing at college codes that do not exist
    wrong = p.sample(max(1, int(len(p)*0.01)), random_state=d+30).index
    p.loc[wrong, "college_id"] = "C999"
    os.makedirs(f"{BASE}/students", exist_ok=True); os.makedirs(f"{BASE}/preferences", exist_ok=True)
    s.sample(frac=1, random_state=d).to_csv(f"{BASE}/students/students_day_{d:02d}.csv", index=False)
    p.to_csv(f"{BASE}/preferences/preferences_day_{d:02d}.csv", index=False)

print("students:", len(students), "| seats:", int(colleges.seats.sum()), "| colleges:", len(colleges))
for sub in ["colleges","students","preferences"]:
    print(sub, sorted(os.listdir(f"{BASE}/{sub}")))
